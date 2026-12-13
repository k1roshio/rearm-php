//! MessagePack encode/decode microbench for ping-like frames.
//!
//! ```bash
//! cargo run -p rearm-protocol --example msgpack_microbench --release
//! ```

use rearm_protocol::{decode_frame, encode_frame, RequestFrame, ResponseFrame};
use std::collections::HashMap;
use std::time::Instant;

fn ping_request() -> RequestFrame {
    let mut headers = HashMap::new();
    headers.insert("host".into(), "127.0.0.1:8000".into());
    headers.insert("user-agent".into(), "vegeta".into());
    RequestFrame {
        method: "GET".into(),
        uri: "/ping".into(),
        headers,
        remote_addr: "127.0.0.1:12345".into(),
        body: Vec::new(),
        form: None,
        files: None,
        control: None,
    }
}

fn ping_response() -> ResponseFrame {
    let mut headers = HashMap::new();
    headers.insert("content-type".into(), "application/json".into());
    ResponseFrame {
        status: 200,
        headers,
        body: br#"{"ok":true,"pong":true}"#.to_vec(),
    }
}

fn bench_encode_req(iters: u32) -> (f64, usize) {
    let req = ping_request();
    let mut bytes = 0usize;
    let t0 = Instant::now();
    for _ in 0..iters {
        let enc = encode_frame(&req).expect("encode");
        bytes = enc.len();
        std::hint::black_box(&enc);
    }
    let ns = t0.elapsed().as_nanos() as f64 / iters as f64;
    (ns, bytes)
}

fn bench_decode_req(iters: u32) -> f64 {
    let enc = encode_frame(&ping_request()).expect("encode");
    let payload = &enc[4..];
    let t0 = Instant::now();
    for _ in 0..iters {
        let _: RequestFrame = decode_frame(payload).expect("decode");
        std::hint::black_box(());
    }
    t0.elapsed().as_nanos() as f64 / iters as f64
}

fn bench_encode_resp(iters: u32) -> (f64, usize) {
    let resp = ping_response();
    let mut bytes = 0usize;
    let t0 = Instant::now();
    for _ in 0..iters {
        let enc = encode_frame(&resp).expect("encode");
        bytes = enc.len();
        std::hint::black_box(&enc);
    }
    let ns = t0.elapsed().as_nanos() as f64 / iters as f64;
    (ns, bytes)
}

fn bench_decode_resp(iters: u32) -> f64 {
    let enc = encode_frame(&ping_response()).expect("encode");
    let payload = &enc[4..];
    let t0 = Instant::now();
    for _ in 0..iters {
        let _: ResponseFrame = decode_frame(payload).expect("decode");
        std::hint::black_box(());
    }
    t0.elapsed().as_nanos() as f64 / iters as f64
}

fn main() {
    let warmup = 50_000;
    let iters = 500_000;
    let _ = bench_encode_req(warmup);
    let _ = bench_decode_req(warmup);
    let _ = bench_encode_resp(warmup);
    let _ = bench_decode_resp(warmup);

    let (enc_req_ns, enc_req_b) = bench_encode_req(iters);
    let dec_req_ns = bench_decode_req(iters);
    let (enc_resp_ns, enc_resp_b) = bench_encode_resp(iters);
    let dec_resp_ns = bench_decode_resp(iters);

    println!("msgpack_microbench iters={iters}");
    println!(
        "request  encode={enc_req_ns:.1} ns/op ({:.3} µs)  wire={enc_req_b} B",
        enc_req_ns / 1000.0
    );
    println!(
        "request  decode={dec_req_ns:.1} ns/op ({:.3} µs)",
        dec_req_ns / 1000.0
    );
    println!(
        "response encode={enc_resp_ns:.1} ns/op ({:.3} µs)  wire={enc_resp_b} B",
        enc_resp_ns / 1000.0
    );
    println!(
        "response decode={dec_resp_ns:.1} ns/op ({:.3} µs)",
        dec_resp_ns / 1000.0
    );
    let roundtrip = enc_req_ns + dec_req_ns + enc_resp_ns + dec_resp_ns;
    println!(
        "roundtrip(codec only)={roundtrip:.1} ns/op ({:.3} µs) — excludes UDS/PHP",
        roundtrip / 1000.0
    );
}
