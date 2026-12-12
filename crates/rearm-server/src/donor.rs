//! Shared warm PHP donor: boots Laravel once, then `pcntl_fork`s children for scale-up.
//!
//! Ownership model (transactional warm fork):
//! 1. PREPARE — Rust issues `operation_id` + SpawnTicket context on the target slot.
//! 2. FORK — donor creates the child and keeps it in `pendingForks` until ACK/Abort.
//! 3. CONNECT — Rust connects to the unique worker socket (identity = path + op).
//! 4. REGISTER — only after connect, open pidfd and register (no bare-PID kill).
//! 5. ACK — donor drops pending; SIGCHLD still reaps. Child is Ready for scheduling.
//! 6. ABORT — on timeout/cancel/connect/register failure donor SIGKILL+waitpid confirms.

use crate::config::Config;
use crate::process::{ProcessRegistry, SpawnGate};
use crate::worker::Worker;
use anyhow::{anyhow, Context, Result};
use rearm_protocol::RequestFrame;
use serde::Deserialize;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::time::timeout;
use tracing::{info, warn};
use uuid::Uuid;

/// Process-wide donor used by every WorkerPool (short and long).
#[derive(Clone)]
pub struct DonorHandle {
    inner: Arc<Mutex<Worker>>,
    /// True when this process successfully booted a fork-capable donor.
    effective: Arc<AtomicBool>,
    fork_ops: Arc<AtomicU64>,
    fork_fallbacks: Arc<AtomicU64>,
}

#[derive(Debug, Deserialize)]
struct ForkResponseBody {
    ok: bool,
    #[serde(default)]
    pid: Option<u32>,
    #[serde(default)]
    operation_id: Option<String>,
    #[serde(default)]
    error: Option<String>,
    #[serde(default)]
    replay: bool,
}

#[derive(Debug, Deserialize)]
struct ForkControlAckBody {
    ok: bool,
    #[serde(default)]
    error: Option<String>,
    #[serde(default)]
    reaped: Option<bool>,
}

/// Whether this host can run transactional warm fork (Linux + pcntl path).
pub fn fork_scale_supported() -> bool {
    cfg!(target_os = "linux")
}

impl DonorHandle {
    /// Cold-boot one PHP process that only handles control `fork` / `shutdown`.
    pub async fn start(config: &Config) -> Result<Self> {
        if !fork_scale_supported() {
            return Err(anyhow!(
                "warm fork requires Linux (pidfd + donor-authoritative abort)"
            ));
        }
        tokio::fs::create_dir_all(&config.sock_dir).await?;
        let processes = Arc::new(ProcessRegistry::new(1));
        let spawn_gate = SpawnGate::new();
        let mut worker = Worker::new(
            0,
            &config.sock_dir,
            config.php_bin.clone(),
            config.worker_script.clone(),
            config.app_root.clone(),
            "donor",
            processes,
            spawn_gate,
        );
        worker.start().await.context("start PHP donor worker")?;
        info!(
            sock = %worker.sock_path.display(),
            pid = ?worker.pid(),
            "PHP donor ready (fork scale-up enabled)"
        );
        Ok(Self {
            inner: Arc::new(Mutex::new(worker)),
            effective: Arc::new(AtomicBool::new(true)),
            fork_ops: Arc::new(AtomicU64::new(0)),
            fork_fallbacks: Arc::new(AtomicU64::new(0)),
        })
    }

    pub fn is_effective(&self) -> bool {
        self.effective.load(Ordering::Relaxed)
    }

    pub fn fork_ops(&self) -> u64 {
        self.fork_ops.load(Ordering::Relaxed)
    }

    pub fn fork_fallbacks(&self) -> u64 {
        self.fork_fallbacks.load(Ordering::Relaxed)
    }

    pub fn record_fallback(&self) {
        self.fork_fallbacks.fetch_add(1, Ordering::Relaxed);
    }

    /// Ask the donor to fork a child listening on `target.sock_path`.
    ///
    /// Transactional: donor owns kill/reap until ACK; Rust registers pidfd only
    /// after a successful socket connect. Failures issue Abort before returning.
    pub async fn fork_into(&self, target: &mut Worker) -> Result<()> {
        if !target.spawn_gate.may_spawn() {
            return Err(anyhow!("fork refused: pool draining"));
        }
        if target.owns_process() {
            return Err(anyhow!(
                "fork refused: slot {} still owns a process/quarantine",
                target.id
            ));
        }

        let operation_id = Uuid::new_v4().to_string();
        target.cleanup_sock().await?;

        let sock = target.sock_path.to_string_lossy().into_owned();
        let id = target.id.to_string();

        let mut headers = HashMap::new();
        headers.insert("rearm-fork-sock".into(), sock);
        headers.insert("rearm-fork-id".into(), id);
        headers.insert("rearm-fork-op".into(), operation_id.clone());

        let frame = RequestFrame {
            method: String::new(),
            uri: String::new(),
            headers,
            remote_addr: String::new(),
            body: Vec::new(),
            form: None,
            files: None,
            control: Some("fork".into()),
        };

        let response = {
            let mut donor = self.inner.lock().await;
            match timeout(Duration::from_secs(10), donor.handle(&frame)).await {
                Ok(Ok(response)) => response,
                Ok(Err(err)) => {
                    donor.stream = None;
                    return Err(err).context("donor fork control");
                }
                Err(_) => {
                    donor.stream = None;
                    // Unknown outcome — abort best-effort so donor does not leak.
                    drop(donor);
                    let _ = self.abort_fork(&operation_id).await;
                    return Err(anyhow!(
                        "donor fork timed out after 10s (abort issued for op={operation_id})"
                    ));
                }
            }
        };

        if response.status != 200 {
            let body = String::from_utf8_lossy(&response.body);
            let _ = self.abort_fork(&operation_id).await;
            return Err(anyhow!(
                "donor fork rejected status={} body={}",
                response.status,
                body
            ));
        }

        let parsed: ForkResponseBody =
            serde_json::from_slice(&response.body).context("parse donor fork JSON body")?;
        if !parsed.ok {
            let _ = self.abort_fork(&operation_id).await;
            return Err(anyhow!(
                "donor fork failed: {}",
                parsed.error.unwrap_or_else(|| "unknown".into())
            ));
        }
        if parsed
            .operation_id
            .as_deref()
            .is_some_and(|op| op != operation_id)
        {
            let _ = self.abort_fork(&operation_id).await;
            return Err(anyhow!("donor fork operation_id mismatch"));
        }
        let pid = parsed
            .pid
            .ok_or_else(|| anyhow!("donor fork ok but missing pid"))?;
        if parsed.replay {
            warn!(
                worker = target.id,
                pid,
                %operation_id,
                "donor returned replay for fork operation_id"
            );
        }

        // CONNECT before register: donor remains kill authority until ACK.
        match target.attach_forked_pending(pid).await {
            Ok(()) => {
                if let Err(err) = self.ack_fork(&operation_id).await {
                    warn!(%err, %operation_id, "fork ACK failed after connect; worker already live");
                }
                self.fork_ops.fetch_add(1, Ordering::Relaxed);
                info!(
                    worker = target.id,
                    pid,
                    %operation_id,
                    "warm fork committed"
                );
                Ok(())
            }
            Err(err) => {
                // ABORT: donor must terminate/reap; do not cold-spawn over a live child.
                match self.abort_fork(&operation_id).await {
                    Ok(()) => {
                        target.clear_failed_attach();
                        Err(err).context("fork attach failed; donor abort confirmed")
                    }
                    Err(abort_err) => {
                        target.quarantine_failed_attach();
                        Err(err).context(format!(
                            "fork attach failed; donor abort incomplete ({abort_err}); quarantined"
                        ))
                    }
                }
            }
        }
    }

    async fn abort_fork(&self, operation_id: &str) -> Result<()> {
        self.control_op("fork-abort", operation_id).await?;
        Ok(())
    }

    async fn ack_fork(&self, operation_id: &str) -> Result<()> {
        self.control_op("fork-ack", operation_id).await?;
        Ok(())
    }

    async fn control_op(&self, control: &str, operation_id: &str) -> Result<()> {
        let mut headers = HashMap::new();
        headers.insert("rearm-fork-op".into(), operation_id.to_string());
        let frame = RequestFrame {
            method: String::new(),
            uri: String::new(),
            headers,
            remote_addr: String::new(),
            body: Vec::new(),
            form: None,
            files: None,
            control: Some(control.into()),
        };
        let mut donor = self.inner.lock().await;
        let response = match timeout(Duration::from_secs(5), donor.handle(&frame)).await {
            Ok(Ok(response)) => response,
            Ok(Err(err)) => {
                donor.stream = None;
                return Err(err).context(format!("donor {control}"));
            }
            Err(_) => {
                donor.stream = None;
                return Err(anyhow!("donor {control} timed out for op={operation_id}"));
            }
        };
        if response.status != 200 {
            return Err(anyhow!(
                "donor {control} status={} body={}",
                response.status,
                String::from_utf8_lossy(&response.body)
            ));
        }
        let parsed: ForkControlAckBody = serde_json::from_slice(&response.body)
            .context(format!("parse donor {control} JSON"))?;
        if !parsed.ok {
            return Err(anyhow!(
                "donor {control} failed: {}",
                parsed.error.unwrap_or_else(|| "unknown".into())
            ));
        }
        if control == "fork-abort" && parsed.reaped == Some(false) {
            warn!(
                %operation_id,
                "donor abort reported unreaped child; monitor/quarantine must reconcile"
            );
        }
        Ok(())
    }

    pub async fn shutdown(&self) {
        let mut donor = self.inner.lock().await;
        if let Err(err) = donor.shutdown().await {
            warn!(%err, "donor shutdown incomplete");
        }
        self.effective.store(false, Ordering::Relaxed);
    }

    /// Snapshot for `/__rearm/metrics`: pid + liveness (+ RSS when available).
    pub async fn metrics_status(&self) -> (Option<u32>, bool, Option<u64>) {
        let mut donor = self.inner.lock().await;
        let pid = donor.pid();
        let alive = donor.is_alive();
        let rss_mb = donor.rss_mb();
        (pid, alive, rss_mb)
    }
}

/// Boot `target` via warm fork when donor is effective; otherwise cold spawn.
///
/// Cold fallback runs only after a confirmed Abort (or when no donor).
pub async fn start_worker(target: &mut Worker, donor: &Option<DonorHandle>) -> Result<()> {
    if let Some(donor) = donor {
        if donor.is_effective() {
            match donor.fork_into(target).await {
                Ok(()) => return Ok(()),
                Err(err) => {
                    warn!(
                        worker = target.id,
                        %err,
                        "warm fork failed; falling back to cold spawn"
                    );
                    donor.record_fallback();
                    if target.owns_process() {
                        return Err(anyhow!(
                            "warm fork left slot {} owned/quarantined; refusing cold spawn",
                            target.id
                        ));
                    }
                }
            }
        }
    }
    target.start().await
}
