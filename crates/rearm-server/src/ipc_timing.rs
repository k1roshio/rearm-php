//! Request-path stage timers with reservoir percentiles (p50/p95/p99).
//!
//! Enabled when `REARM_IPC_TIMING=1`. Cheap atomics + lock-free ring samples;
//! exposed on `/__rearm/metrics` under `ipc_timing` / `path_timing`.
//!
//! Stages match the P1 path decomposition:
//! HTTP ingress → pool acquisition → Rust encode → UDS write →
//! PHP decode → hydrate → Octane → Laravel → response prep → cleanup →
//! UDS return → Rust decode → HTTP egress.

use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};

const HIST_CAP: usize = 4096;

static ENABLED: AtomicBool = AtomicBool::new(false);

static PAYLOAD_OUT: AtomicU64 = AtomicU64::new(0);
static PAYLOAD_IN: AtomicU64 = AtomicU64::new(0);
static PAYLOAD_OUT_N: AtomicU64 = AtomicU64::new(0);
static PAYLOAD_IN_N: AtomicU64 = AtomicU64::new(0);

/// Named path stages (order used in metrics JSON).
#[derive(Clone, Copy, Debug)]
#[repr(usize)]
pub enum Stage {
    HttpIngress = 0,
    PoolAcquisition = 1,
    RustEncode = 2,
    UdsWrite = 3,
    PhpDecode = 4,
    PhpHydrate = 5,
    OctaneLifecycle = 6,
    LaravelExecution = 7,
    PhpResponsePrep = 8,
    PhpCleanup = 9,
    UdsReturn = 10,
    RustDecode = 11,
    HttpEgress = 12,
    // P1.1 Laravel execution sub-stages (from x-rearm-path-us l.* keys)
    LaravelKernel = 13,
    LaravelGlobalMw = 14,
    LaravelRoute = 15,
    LaravelRouteMw = 16,
    LaravelController = 17,
    LaravelException = 18,
    LaravelRespNorm = 19,
    LaravelTerminate = 20,
    // P1.2 hydrate sub-spans
    HydrateServer = 21,
    HydrateCookies = 22,
    HydrateCreate = 23,
    // Octane lifecycle peel-out
    LaravelPreRecv = 24,
    LaravelRecv = 25,
    LaravelTermEvt = 26,
    LaravelHandled = 27,
}

const STAGE_COUNT: usize = 28;

const STAGE_KEYS: [&str; STAGE_COUNT] = [
    "http_ingress",
    "pool_acquisition",
    "rust_encode",
    "uds_write",
    "php_decode",
    "php_hydrate",
    "octane_lifecycle",
    "laravel_execution",
    "php_response_prep",
    "php_cleanup",
    "uds_return",
    "rust_decode",
    "http_egress",
    "laravel_kernel",
    "laravel_global_mw",
    "laravel_route",
    "laravel_route_mw",
    "laravel_controller",
    "laravel_exception",
    "laravel_resp_norm",
    "laravel_terminate",
    "hydrate_server",
    "hydrate_cookies",
    "hydrate_create",
    "laravel_pre_recv",
    "laravel_recv",
    "laravel_term_evt",
    "laravel_handled",
];

struct StageHist {
    /// Microseconds (truncated from ns at record time for compact storage).
    samples: Box<[AtomicU64]>,
    seq: AtomicU64,
    n: AtomicU64,
    sum_ns: AtomicU64,
}

impl StageHist {
    fn new() -> Self {
        let mut v = Vec::with_capacity(HIST_CAP);
        for _ in 0..HIST_CAP {
            v.push(AtomicU64::new(0));
        }
        Self {
            samples: v.into_boxed_slice(),
            seq: AtomicU64::new(0),
            n: AtomicU64::new(0),
            sum_ns: AtomicU64::new(0),
        }
    }

    #[inline]
    fn record_ns(&self, ns: u64) {
        let us = ns / 1000;
        let i = (self.seq.fetch_add(1, Ordering::Relaxed) % HIST_CAP as u64) as usize;
        self.samples[i].store(us, Ordering::Relaxed);
        self.n.fetch_add(1, Ordering::Relaxed);
        self.sum_ns.fetch_add(ns, Ordering::Relaxed);
    }

    fn snapshot(&self) -> Value {
        let n = self.n.load(Ordering::Relaxed);
        if n == 0 {
            return json!({
                "n": 0,
                "avg_us": 0.0,
                "p50_us": 0.0,
                "p95_us": 0.0,
                "p99_us": 0.0,
            });
        }
        let sum_ns = self.sum_ns.load(Ordering::Relaxed);
        let avg_us = round3((sum_ns as f64 / n as f64) / 1000.0);

        let sample_n = (n as usize).min(HIST_CAP);
        let mut buf = Vec::with_capacity(sample_n);
        for i in 0..sample_n {
            buf.push(self.samples[i].load(Ordering::Relaxed));
        }
        buf.sort_unstable();
        let p50 = percentile_us(&buf, 50);
        let p95 = percentile_us(&buf, 95);
        let p99 = percentile_us(&buf, 99);

        json!({
            "n": n,
            "samples": sample_n,
            "avg_us": avg_us,
            "p50_us": p50,
            "p95_us": p95,
            "p99_us": p99,
        })
    }

    fn reset(&self) {
        self.n.store(0, Ordering::Relaxed);
        self.seq.store(0, Ordering::Relaxed);
        self.sum_ns.store(0, Ordering::Relaxed);
    }
}

fn hists() -> &'static [StageHist; STAGE_COUNT] {
    static HISTS: OnceLock<[StageHist; STAGE_COUNT]> = OnceLock::new();
    HISTS.get_or_init(|| std::array::from_fn(|_| StageHist::new()))
}

fn named_hists() -> &'static Mutex<HashMap<String, StageHist>> {
    static NAMED: OnceLock<Mutex<HashMap<String, StageHist>>> = OnceLock::new();
    NAMED.get_or_init(|| Mutex::new(HashMap::new()))
}

fn record_named(name: &str, ns: u64) {
    if !enabled() || name.is_empty() {
        return;
    }
    let mut map = named_hists().lock().unwrap_or_else(|e| e.into_inner());
    // Cap cardinality to avoid unbounded growth from unexpected keys.
    if map.len() >= 96 && !map.contains_key(name) {
        return;
    }
    map.entry(name.to_string())
        .or_insert_with(StageHist::new)
        .record_ns(ns);
}

fn round3(v: f64) -> f64 {
    (v * 1000.0).round() / 1000.0
}

fn percentile_us(sorted: &[u64], pct: u8) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let n = sorted.len();
    // Nearest-rank: ceil(pct/100 * n) - 1
    let rank = ((pct as usize * n + 99) / 100).saturating_sub(1).min(n - 1);
    sorted[rank] as f64
}

pub fn init_from_env() {
    // 0=off, 1=aggregate stages, 2=+listener detail (PHP-side). Rust records
    // whatever PHP sends whenever level >= 1.
    let on = std::env::var("REARM_IPC_TIMING")
        .map(|v| {
            matches!(
                v.as_str(),
                "1" | "2" | "true" | "yes" | "on" | "detail"
            )
        })
        .unwrap_or(false);
    ENABLED.store(on, Ordering::Relaxed);
}

#[inline]
pub fn enabled() -> bool {
    ENABLED.load(Ordering::Relaxed)
}

#[inline]
pub fn record(stage: Stage, ns: u64) {
    if !enabled() {
        return;
    }
    hists()[stage as usize].record_ns(ns);
}

#[inline]
pub fn record_encode(ns: u64, bytes: u64) {
    record(Stage::RustEncode, ns);
    if enabled() {
        PAYLOAD_OUT.fetch_add(bytes, Ordering::Relaxed);
        PAYLOAD_OUT_N.fetch_add(1, Ordering::Relaxed);
    }
}

#[inline]
pub fn record_write(ns: u64) {
    record(Stage::UdsWrite, ns);
}

#[inline]
pub fn record_read(ns: u64, bytes: u64) {
    record(Stage::UdsReturn, ns);
    if enabled() {
        PAYLOAD_IN.fetch_add(bytes, Ordering::Relaxed);
        PAYLOAD_IN_N.fetch_add(1, Ordering::Relaxed);
    }
}

#[inline]
pub fn record_decode(ns: u64) {
    record(Stage::RustDecode, ns);
}

/// Parse `x-rearm-path-us` header from PHP and record PHP stages.
/// Format: `decode=12;hydrate=45;octane=80;laravel=900;resp=30;cleanup=40;l.kernel=10;...` (µs).
pub fn ingest_php_path_header(value: &str) {
    if !enabled() {
        return;
    }
    for part in value.split(';') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let Some((k, v)) = part.split_once('=') else {
            continue;
        };
        let Ok(us) = v.trim().parse::<u64>() else {
            continue;
        };
        let ns = us.saturating_mul(1000);
        let stage = match k.trim() {
            "decode" => Stage::PhpDecode,
            "hydrate" => Stage::PhpHydrate,
            "octane" => Stage::OctaneLifecycle,
            "laravel" => Stage::LaravelExecution,
            "resp" | "response" => Stage::PhpResponsePrep,
            "cleanup" => Stage::PhpCleanup,
            "l.kernel" => Stage::LaravelKernel,
            "l.global_mw" => Stage::LaravelGlobalMw,
            "l.route" => Stage::LaravelRoute,
            "l.route_mw" => Stage::LaravelRouteMw,
            "l.controller" => Stage::LaravelController,
            "l.exception" => Stage::LaravelException,
            "l.resp_norm" => Stage::LaravelRespNorm,
            "l.terminate" => Stage::LaravelTerminate,
            "l.pre_recv" => Stage::LaravelPreRecv,
            "l.recv" => Stage::LaravelRecv,
            "l.term_evt" => Stage::LaravelTermEvt,
            "l.handled" => Stage::LaravelHandled,
            "h.server" => Stage::HydrateServer,
            "h.cookies" => Stage::HydrateCookies,
            "h.create" => Stage::HydrateCreate,
            key if key.starts_with("l.rr.") || key.starts_with("rr.") => {
                let name = key.rsplit_once('.').map(|(_, n)| n).unwrap_or(key);
                record_named(name, ns);
                continue;
            }
            key if key.starts_with("l.rt.") || key.starts_with("rt.") => {
                let name = key.rsplit_once('.').map(|(_, n)| n).unwrap_or(key);
                record_named(&format!("term:{name}"), ns);
                continue;
            }
            _ => continue,
        };
        record(stage, ns);
    }
}

/// Reset all stage histograms (for per-path bench snapshots).
pub fn reset() {
    for h in hists().iter() {
        h.reset();
    }
    if let Ok(mut map) = named_hists().lock() {
        map.clear();
    }
    PAYLOAD_OUT.store(0, Ordering::Relaxed);
    PAYLOAD_IN.store(0, Ordering::Relaxed);
    PAYLOAD_OUT_N.store(0, Ordering::Relaxed);
    PAYLOAD_IN_N.store(0, Ordering::Relaxed);
}

/// Snapshot for metrics JSON (does not reset).
pub fn snapshot_json() -> Value {
    if !enabled() {
        return json!({ "enabled": false });
    }

    let mut stages = serde_json::Map::new();
    // uds_return blocks until PHP finishes + writes, so it already includes PHP stages.
    // Report rust-side and php-side sums separately to avoid double-counting.
    let mut rust_p50 = 0.0f64;
    let mut php_p50 = 0.0f64;
    for (i, key) in STAGE_KEYS.iter().enumerate() {
        let snap = hists()[i].snapshot();
        if let Some(p50) = snap.get("p50_us").and_then(|v| v.as_f64()) {
            match *key {
                "php_decode" | "php_hydrate" | "octane_lifecycle" | "laravel_execution"
                | "php_response_prep" | "php_cleanup" => php_p50 += p50,
                // Sub-spans are subsets of laravel_execution / php_hydrate — exclude from sums.
                "laravel_kernel" | "laravel_global_mw" | "laravel_route" | "laravel_route_mw"
                | "laravel_controller" | "laravel_exception" | "laravel_resp_norm"
                | "laravel_terminate" | "hydrate_server" | "hydrate_cookies" | "hydrate_create"
                | "laravel_pre_recv" | "laravel_recv" | "laravel_term_evt" | "laravel_handled" => {}
                "uds_return" => {} // overlaps PHP; shown raw, excluded from sums
                _ => rust_p50 += p50,
            }
        }
        stages.insert((*key).into(), snap);
    }
    let sum_p50 = rust_p50 + php_p50;

    let mut laravel_detail = serde_json::Map::new();
    for key in [
        "laravel_pre_recv",
        "laravel_recv",
        "laravel_kernel",
        "laravel_global_mw",
        "laravel_route",
        "laravel_route_mw",
        "laravel_controller",
        "laravel_exception",
        "laravel_resp_norm",
        "laravel_terminate",
        "laravel_term_evt",
        "laravel_handled",
    ] {
        if let Some(v) = stages.get(key) {
            laravel_detail.insert(key.strip_prefix("laravel_").unwrap_or(key).into(), v.clone());
        }
    }
    let mut hydrate_detail = serde_json::Map::new();
    for key in ["hydrate_server", "hydrate_cookies", "hydrate_create"] {
        if let Some(v) = stages.get(key) {
            hydrate_detail.insert(key.strip_prefix("hydrate_").unwrap_or(key).into(), v.clone());
        }
    }
    let mut octane_listeners = serde_json::Map::new();
    if let Ok(map) = named_hists().lock() {
        let mut pairs: Vec<_> = map.iter().collect();
        pairs.sort_by_key(|(k, _)| (*k).clone());
        for (name, hist) in pairs {
            octane_listeners.insert(name.clone(), hist.snapshot());
        }
    }

    let out_n = PAYLOAD_OUT_N.load(Ordering::Relaxed);
    let in_n = PAYLOAD_IN_N.load(Ordering::Relaxed);
    let out_b = PAYLOAD_OUT.load(Ordering::Relaxed);
    let in_b = PAYLOAD_IN.load(Ordering::Relaxed);

    // Backward-compatible aliases used by older dashboards.
    let encode = stages.get("rust_encode").cloned().unwrap_or(json!({}));
    let write = stages.get("uds_write").cloned().unwrap_or(json!({}));
    let read = stages.get("uds_return").cloned().unwrap_or(json!({}));
    let decode = stages.get("rust_decode").cloned().unwrap_or(json!({}));

    json!({
        "enabled": true,
        "stages": stages,
        "laravel_detail": laravel_detail,
        "hydrate_detail": hydrate_detail,
        "octane_listeners": octane_listeners,
        "path_p50_sum_us": round3(sum_p50),
        "rust_p50_sum_us": round3(rust_p50),
        "php_p50_sum_us": round3(php_p50),
        "note": "uds_return overlaps PHP; laravel_detail/hydrate_detail are subsets — excluded from path_p50_sum_us",
        "encode_n": encode.get("n").and_then(|v| v.as_u64()).unwrap_or(0),
        "encode_avg_us": encode.get("avg_us").and_then(|v| v.as_f64()).unwrap_or(0.0),
        "encode_p50_us": encode.get("p50_us").and_then(|v| v.as_f64()).unwrap_or(0.0),
        "write_n": write.get("n").and_then(|v| v.as_u64()).unwrap_or(0),
        "write_avg_us": write.get("avg_us").and_then(|v| v.as_f64()).unwrap_or(0.0),
        "write_p50_us": write.get("p50_us").and_then(|v| v.as_f64()).unwrap_or(0.0),
        "read_n": read.get("n").and_then(|v| v.as_u64()).unwrap_or(0),
        "read_avg_us": read.get("avg_us").and_then(|v| v.as_f64()).unwrap_or(0.0),
        "read_p50_us": read.get("p50_us").and_then(|v| v.as_f64()).unwrap_or(0.0),
        "decode_n": decode.get("n").and_then(|v| v.as_u64()).unwrap_or(0),
        "decode_avg_us": decode.get("avg_us").and_then(|v| v.as_f64()).unwrap_or(0.0),
        "decode_p50_us": decode.get("p50_us").and_then(|v| v.as_f64()).unwrap_or(0.0),
        "payload_out_bytes": out_b,
        "payload_in_bytes": in_b,
        "payload_out_avg": if out_n == 0 { 0 } else { out_b / out_n },
        "payload_in_avg": if in_n == 0 { 0 } else { in_b / in_n },
        "ipc_avg_us": round3(
            encode.get("avg_us").and_then(|v| v.as_f64()).unwrap_or(0.0)
                + write.get("avg_us").and_then(|v| v.as_f64()).unwrap_or(0.0)
                + read.get("avg_us").and_then(|v| v.as_f64()).unwrap_or(0.0)
                + decode.get("avg_us").and_then(|v| v.as_f64()).unwrap_or(0.0)
        ),
    })
}
