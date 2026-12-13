use crate::process::{KillOutcome, ProcessRegistry, SpawnGate};
use crate::protocol_io::{read_response, write_frame, write_request};
#[cfg(unix)]
use anyhow::Context;
use anyhow::{anyhow, Result};
use rearm_protocol::RequestFrame;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use sysinfo::{Pid, ProcessesToUpdate, System};
use tokio::process::Child;
use tokio::time::{sleep, timeout};
use tracing::{info, warn};

#[cfg(unix)]
use std::process::Stdio;
#[cfg(unix)]
use tokio::net::UnixStream;
#[cfg(unix)]
use tokio::process::Command;

/// Transport used to talk to a PHP worker.
///
/// Production target is Linux/WSL Unix domain sockets. On non-Unix hosts the
/// type still compiles so `cargo check` works, but workers will not start.
#[cfg(unix)]
type WorkerStream = UnixStream;

#[cfg(not(unix))]
type WorkerStream = tokio::net::TcpStream;

/// A single long-lived PHP worker process and its socket connection.
pub struct Worker {
    pub id: usize,
    /// Pool namespace (`worker` / `long` / `donor`) for cross-pool pending keys.
    pub pool_key: String,
    #[cfg_attr(not(unix), allow(dead_code))]
    pub sock_path: PathBuf,
    #[cfg_attr(not(unix), allow(dead_code))]
    pub php_bin: PathBuf,
    #[cfg_attr(not(unix), allow(dead_code))]
    pub worker_script: PathBuf,
    #[cfg_attr(not(unix), allow(dead_code))]
    pub app_root: PathBuf,
    /// OS child when spawned via `Command` (cold start / donor itself).
    pub child: Option<Child>,
    /// PID when created by PHP `pcntl_fork` (no Rust Child handle).
    pub forked_pid: Option<u32>,
    /// Supervisor process registry (shared with the pool force-kill path).
    processes: Arc<ProcessRegistry>,
    /// Shared drain/spawn authorization (checked inside start, not via stale bool).
    pub(crate) spawn_gate: Arc<SpawnGate>,
    /// Generation token from the last successful registry registration.
    registration: Option<u64>,
    /// Set when SIGKILL failed; blocks restart until supervisor clears.
    quarantined: bool,
    /// Donor-death unresolved with no child identity — Empty / cold spawn is safe.
    release_without_identity: bool,
    /// Warm-fork op in flight (before pid/registration) — blocks Empty reuse.
    fork_resolving: bool,
    /// Active warm-fork operation id while resolving (supervisor token).
    fork_op: Option<String>,
    /// Remote Abort/NeverCreated proved; local kill/reap still pending.
    /// Keeps `fork_op` + generation so cancelled local reap can retry apply.
    remote_terminal: Option<RemoteTerminalProof>,
    /// Bounded last successfully applied terminal (op, generation) for replay.
    last_applied_fork: Option<(String, u64)>,
    /// Scheduler start incarnation for this attempt (pool:slot:generation).
    pub start_generation: u64,
    pub stream: Option<WorkerStream>,
    pub requests_handled: u64,
    /// Last RSS sample from the pool monitor (avoids `/proc` on the request path).
    pub cached_rss_mb: Option<u64>,
}

/// Durable proof that the donor reached a cold-safe terminal outcome.
#[derive(Debug, Clone)]
pub struct RemoteTerminalProof {
    pub op: String,
    pub generation: u64,
    #[allow(dead_code)] // retained for metrics / retry diagnostics
    pub outcome: crate::donor::ForkOutcome,
}

impl Worker {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        id: usize,
        sock_dir: &Path,
        php_bin: PathBuf,
        worker_script: PathBuf,
        app_root: PathBuf,
        sock_prefix: &str,
        processes: Arc<ProcessRegistry>,
        spawn_gate: Arc<SpawnGate>,
    ) -> Self {
        let sock_path = sock_dir.join(format!("{sock_prefix}-{id}.sock"));
        Self {
            id,
            pool_key: sock_prefix.to_string(),
            sock_path,
            php_bin,
            worker_script,
            app_root,
            child: None,
            forked_pid: None,
            processes,
            spawn_gate,
            registration: None,
            quarantined: false,
            release_without_identity: false,
            fork_resolving: false,
            fork_op: None,
            remote_terminal: None,
            last_applied_fork: None,
            start_generation: 0,
            stream: None,
            requests_handled: 0,
            cached_rss_mb: None,
        }
    }

    /// Stable key across short/long pools that share a donor.
    pub fn slot_key(&self) -> String {
        format!("{}:{}", self.pool_key, self.id)
    }

    pub fn pid(&self) -> Option<u32> {
        self.forked_pid
            .or_else(|| self.child.as_ref().and_then(|c| c.id()))
    }

    #[cfg_attr(not(unix), allow(dead_code))]
    fn publish_process(&mut self) -> Result<()> {
        let Some(pid) = self.pid() else {
            return Err(anyhow!("worker {} has no pid to register", self.id));
        };
        let gen = self
            .processes
            .register(self.id, pid)
            .map_err(|err| anyhow!("register process identity pid={pid}: {err}"))?;
        self.registration = Some(gen);
        Ok(())
    }

    /// True when this slot still owns a live process, pidfd registration, or an
    /// in-flight fork whose child identity is not yet proven dead.
    ///
    /// A quarantine flag with **no** PID/registration must not occupy capacity
    /// forever: donor-death unresolved ops quarantine the slot, then the
    /// monitor must be able to Empty it for a replacement spawn.
    pub fn owns_process(&self) -> bool {
        let has_identity = self.registration.is_some()
            || self.child.is_some()
            || self.forked_pid.is_some()
            || self.remote_terminal.is_some();
        if has_identity {
            return true;
        }
        if self.release_without_identity {
            return false;
        }
        self.fork_resolving
    }

    /// Quarantine leftover with no process identity — safe to Empty / cold spawn.
    pub fn quarantine_holds_no_identity(&self) -> bool {
        self.quarantined && !self.owns_process()
    }

    /// Durable local mark for an in-flight warm-fork operation.
    pub fn mark_fork_resolving(&mut self, op: &str) {
        self.fork_resolving = true;
        self.fork_op = Some(op.to_string());
    }

    /// Clear resolving flag after successful commit (process still owned via registration).
    /// Returns false when the op token does not match (StaleCompletion).
    pub fn clear_fork_resolving_only(&mut self, expected_op: &str) -> bool {
        if self.fork_op.as_deref() != Some(expected_op) {
            return false;
        }
        self.fork_resolving = false;
        self.fork_op = None;
        true
    }

    pub fn fork_op(&self) -> Option<&str> {
        self.fork_op.as_deref()
    }

    /// Spawn the PHP process and wait until the socket accepts connections.
    pub async fn start(&mut self) -> Result<()> {
        if self.owns_process() {
            return Err(anyhow!(
                "spawn refused: slot {} still owns a process",
                self.id
            ));
        }
        if self.quarantine_holds_no_identity() {
            self.clear_failed_attach();
        }
        let ticket = self
            .spawn_gate
            .try_begin_start()
            .ok_or_else(|| anyhow!("spawn refused: pool draining"))?;
        #[cfg(not(unix))]
        {
            let _ = self.id;
            drop(ticket);
            Err(anyhow!(
                "rearm-server PHP workers require Unix domain sockets (Linux/WSL)"
            ))
        }

        #[cfg(unix)]
        {
            self.cleanup_sock().await?;
            if !self.spawn_gate.may_spawn() {
                drop(ticket);
                return Err(anyhow!("spawn refused: pool draining"));
            }

            let role = if self
                .sock_path
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("donor-"))
            {
                "donor"
            } else {
                "worker"
            };

            // Do not leak rearm-server supervisor knobs into PHP. Keep Laravel /
            // app env (APP_*, DB_*, …) and only the REARM_* keys workers need.
            let mut cmd = Command::new(&self.php_bin);
            cmd.arg(&self.worker_script)
                .env_clear()
                .envs(std::env::vars().filter(|(key, _)| !key.starts_with("REARM_")))
                .env("REARM_SOCK", &self.sock_path)
                .env("REARM_APP_ROOT", &self.app_root)
                .env("REARM_WORKER_ID", self.id.to_string())
                .env("REARM_WORKER_ROLE", role)
                .env(
                    "REARM_UPLOAD_DIR",
                    std::env::var("REARM_UPLOAD_DIR").unwrap_or_else(|_| "/var/www/uploads".into()),
                )
                .env(
                    "REARM_TRUSTED_PROXIES",
                    std::env::var("REARM_TRUSTED_PROXIES").unwrap_or_default(),
                )
                .env(
                    "REARM_IPC_TIMING",
                    std::env::var("REARM_IPC_TIMING").unwrap_or_else(|_| "0".into()),
                )
                .env(
                    "REARM_IPC_TIMING_SAMPLE_PCT",
                    std::env::var("REARM_IPC_TIMING_SAMPLE_PCT").unwrap_or_else(|_| "100".into()),
                )
                .env(
                    "REARM_OCTANE_FLUSH_FASTPATH",
                    std::env::var("REARM_OCTANE_FLUSH_FASTPATH").unwrap_or_else(|_| "1".into()),
                )
                .env(
                    "REARM_OCTANE_TERMINATE_FASTPATH",
                    std::env::var("REARM_OCTANE_TERMINATE_FASTPATH").unwrap_or_else(|_| "0".into()),
                )
                .env(
                    "REARM_OCTANE_GIVE_NEW_BATCH",
                    std::env::var("REARM_OCTANE_GIVE_NEW_BATCH").unwrap_or_else(|_| "0".into()),
                )
                .env(
                    "REARM_OCTANE_HYDRATE_DIRECT",
                    std::env::var("REARM_OCTANE_HYDRATE_DIRECT").unwrap_or_else(|_| "0".into()),
                )
                .stdin(Stdio::null())
                .stdout(Stdio::inherit())
                .stderr(Stdio::inherit())
                .kill_on_drop(true);

            // Final gate check immediately before OS spawn.
            if !self.spawn_gate.may_spawn() {
                drop(ticket);
                return Err(anyhow!("spawn refused: pool draining"));
            }

            info!(
                worker = self.id,
                sock = %self.sock_path.display(),
                "spawning PHP worker"
            );
            let child = match cmd.spawn() {
                Ok(c) => c,
                Err(err) => {
                    drop(ticket);
                    return Err(err).with_context(|| {
                        format!(
                            "spawn {} {}",
                            self.php_bin.display(),
                            self.worker_script.display()
                        )
                    });
                }
            };
            self.child = Some(child);
            self.forked_pid = None;
            self.cached_rss_mb = None;
            self.requests_handled = 0;
            self.stream = None;
            // Register before connect retry so force-kill can find the child.
            if let Err(err) = self.publish_process() {
                // Keep Child until wait confirms exit — never drop without reap.
                if let Err(reap_err) = self.kill_child_and_wait(Duration::from_secs(2)).await {
                    self.quarantined = true;
                    drop(ticket);
                    return Err(err).context(reap_err);
                }
                drop(ticket);
                return Err(err);
            }

            match self.connect_with_retry(Duration::from_secs(10)).await {
                Ok(()) => {
                    drop(ticket);
                    Ok(())
                }
                Err(err) => {
                    if let Err(reap_err) = self.force_kill_and_reap().await {
                        drop(ticket);
                        return Err(err).context(reap_err);
                    }
                    drop(ticket);
                    Err(err)
                }
            }
        }
    }

    /// `start_kill` + `Child.wait` without releasing the handle early.
    #[cfg_attr(not(unix), allow(dead_code))]
    async fn kill_child_and_wait(&mut self, limit: Duration) -> Result<()> {
        if let Some(child) = self.child.as_mut() {
            let _ = child.start_kill();
        }
        self.wait_child_exit(limit).await
    }

    async fn wait_child_exit(&mut self, limit: Duration) -> Result<()> {
        let Some(child) = self.child.as_mut() else {
            return Ok(());
        };
        match timeout(limit, child.wait()).await {
            Ok(Ok(_status)) => {
                self.child = None;
                Ok(())
            }
            Ok(Err(err)) => Err(anyhow!("child wait failed: {err}")),
            Err(_) => Err(anyhow!(
                "worker {} child unreaped after {}",
                self.id,
                limit.as_secs()
            )),
        }
    }

    /// Open pidfd / register identity for a donor-forked child (before connect).
    ///
    /// Caller must then `fork-pin` on the donor so PHP may release the identity
    /// pin, then [`connect_forked_pending`].
    pub fn register_forked_identity(&mut self, pid: u32) -> Result<()> {
        if !self.spawn_gate.may_spawn() {
            return Err(anyhow!("attach refused: pool draining"));
        }
        #[cfg(not(unix))]
        {
            let _ = pid;
            Err(anyhow!(
                "rearm-server PHP workers require Unix domain sockets (Linux/WSL)"
            ))
        }
        #[cfg(unix)]
        {
            self.child = None;
            self.forked_pid = Some(pid);
            self.requests_handled = 0;
            self.cached_rss_mb = None;
            self.stream = None;
            if let Err(err) = self.publish_process() {
                self.forked_pid = None;
                return Err(err);
            }
            Ok(())
        }
    }

    /// Connect after identity is registered and donor pin released.
    pub async fn connect_forked_pending(&mut self) -> Result<()> {
        if !self.spawn_gate.may_spawn() {
            return Err(anyhow!("attach refused: pool draining"));
        }
        let pid = self.forked_pid.ok_or_else(|| {
            anyhow!("connect_forked_pending: missing forked_pid (register identity first)")
        })?;
        #[cfg(not(unix))]
        {
            let _ = pid;
            Err(anyhow!(
                "rearm-server PHP workers require Unix domain sockets (Linux/WSL)"
            ))
        }
        #[cfg(unix)]
        {
            match self.connect_with_retry(Duration::from_secs(10)).await {
                Ok(()) => {
                    info!(
                        worker = self.id,
                        pid,
                        pool = %self.pool_key,
                        gen = self.start_generation,
                        "attached forked PHP worker (pending ACK)"
                    );
                    Ok(())
                }
                Err(err) => {
                    self.stream = None;
                    Err(err)
                }
            }
        }
    }

    /// After confirmed donor Abort: drop local fork bookkeeping so cold spawn may proceed.
    pub fn clear_failed_attach(&mut self) {
        self.stream = None;
        self.forked_pid = None;
        self.fork_resolving = false;
        self.fork_op = None;
        self.remote_terminal = None;
        if let Some(gen) = self.registration.take() {
            self.processes.clear_if_generation(self.id, gen);
        }
        self.quarantined = false;
        self.release_without_identity = false;
    }

    /// Begin LocalCleanupPending: keep op/gen proof across await cancellation.
    /// Does **not** clear `fork_op` until [`Self::finish_remote_terminal_cleanup`].
    pub fn begin_remote_terminal_cleanup(
        &mut self,
        expected_op: &str,
        expected_gen: u64,
        outcome: crate::donor::ForkOutcome,
    ) -> crate::donor::ApplyResult {
        if self
            .last_applied_fork
            .as_ref()
            .is_some_and(|(op, gen)| op == expected_op && *gen == expected_gen)
        {
            return crate::donor::ApplyResult::AlreadyApplied;
        }
        if self.start_generation != expected_gen {
            return crate::donor::ApplyResult::StaleGeneration;
        }
        if let Some(rt) = &self.remote_terminal {
            if rt.op == expected_op && rt.generation == expected_gen {
                // Resume local cleanup after a prior cancelled attempt.
                self.fork_resolving = false;
                self.quarantined = false;
                self.stream = None;
                return crate::donor::ApplyResult::Retry;
            }
            return crate::donor::ApplyResult::StaleGeneration;
        }
        if self.fork_op.as_deref() != Some(expected_op) {
            return crate::donor::ApplyResult::StaleGeneration;
        }
        self.remote_terminal = Some(RemoteTerminalProof {
            op: expected_op.to_string(),
            generation: expected_gen,
            outcome,
        });
        // Allow force_kill_and_reap; keep fork_op for idempotent retries.
        self.fork_resolving = false;
        self.quarantined = false;
        self.stream = None;
        crate::donor::ApplyResult::Retry
    }

    /// Complete local kill/reap after remote terminal; clears tokens only on success.
    pub async fn finish_remote_terminal_cleanup(
        &mut self,
        expected_op: &str,
    ) -> Result<crate::donor::ApplyResult> {
        if self
            .last_applied_fork
            .as_ref()
            .is_some_and(|(op, _)| op == expected_op)
            && self.remote_terminal.is_none()
            && self.fork_op.is_none()
        {
            return Ok(crate::donor::ApplyResult::AlreadyApplied);
        }
        let Some(rt) = self.remote_terminal.clone() else {
            return Ok(crate::donor::ApplyResult::OwnerMissing);
        };
        if rt.op != expected_op {
            return Ok(crate::donor::ApplyResult::StaleGeneration);
        }
        // Remote proof (NeverCreated / AbortedReaped) may clear empty local slot.
        // LocalReapRequired without pidfd/Child cannot invent terminal success.
        if self.registration.is_none() && self.child.is_none() {
            if rt.outcome.is_remote_reap_proof() {
                self.forked_pid = None;
                self.clear_failed_attach();
                self.last_applied_fork = Some((rt.op, rt.generation));
                return Ok(crate::donor::ApplyResult::Applied);
            }
            // LocalReapRequired / Unknown: keep quarantine until identity is proven dead.
            self.quarantined = true;
            self.fork_resolving = false;
            return Ok(crate::donor::ApplyResult::Retry);
        }
        if let Err(err) = self.force_kill_and_reap().await {
            // Keep remote_terminal + fork_op for retry; quarantine visibly.
            self.quarantined = true;
            self.fork_resolving = false;
            return Err(err);
        }
        self.clear_failed_attach();
        self.last_applied_fork = Some((rt.op, rt.generation));
        Ok(crate::donor::ApplyResult::Applied)
    }

    /// Abort incomplete — keep quarantine so nothing reuses the slot blindly.
    pub fn quarantine_failed_attach(&mut self, op: Option<&str>) {
        self.stream = None;
        self.fork_resolving = true;
        if let Some(op) = op {
            self.fork_op = Some(op.to_string());
        }
        // Keep registration / forked_pid if present so force paths can still signal.
        self.quarantined = true;
    }

    /// Donor process gone, no child PID: keep quarantine until monitor/start
    /// clears it, but do not pretend the slot still owns a process.
    pub fn quarantine_donor_dead_unresolved(&mut self, op: Option<&str>) {
        self.quarantine_failed_attach(op);
        self.release_without_identity = true;
        self.fork_resolving = false;
    }

    pub async fn cleanup_sock(&self) -> Result<()> {
        #[cfg(unix)]
        {
            if self.sock_path.exists() {
                let _ = tokio::fs::remove_file(&self.sock_path).await;
            }
            if let Some(parent) = self.sock_path.parent() {
                tokio::fs::create_dir_all(parent).await?;
            }
        }
        Ok(())
    }

    #[cfg(unix)]
    async fn connect_with_retry(&mut self, limit: Duration) -> Result<()> {
        let start = tokio::time::Instant::now();
        loop {
            if !self.is_alive() {
                return Err(anyhow!("worker {} process exited during connect", self.id));
            }

            match UnixStream::connect(&self.sock_path).await {
                Ok(stream) => {
                    self.stream = Some(stream);
                    info!(worker = self.id, "connected to PHP worker socket");
                    return Ok(());
                }
                Err(err) => {
                    if start.elapsed() > limit {
                        return Err(anyhow!(
                            "timed out connecting to worker {} at {}: {err}",
                            self.id,
                            self.sock_path.display()
                        ));
                    }
                    sleep(Duration::from_millis(50)).await;
                }
            }
        }
    }

    /// Reattach to an existing PHP process socket. Never spawns.
    pub async fn reconnect_existing(&mut self) -> Result<()> {
        if self.stream.is_some() {
            return Ok(());
        }
        if !self.is_alive() {
            return Err(anyhow!("worker {} process not alive", self.id));
        }
        #[cfg(unix)]
        {
            return self.connect_with_retry(Duration::from_secs(5)).await;
        }
        #[cfg(not(unix))]
        {
            Err(anyhow!(
                "rearm-server PHP workers require Unix domain sockets (Linux/WSL)"
            ))
        }
    }

    /// Ensure a live stream without spawning a new PHP process.
    pub async fn ensure_connected(&mut self) -> Result<()> {
        self.reconnect_existing().await
    }

    /// Send a request frame and await the matching response.
    ///
    /// Write failures are **not** retried: a partial write has unknown outcome
    /// and must not double-dispatch side effects. Supervisor recovers the slot.
    pub async fn handle(
        &mut self,
        request: &RequestFrame,
    ) -> Result<rearm_protocol::ResponseFrame> {
        self.ensure_connected().await?;

        {
            let stream = self
                .stream
                .as_mut()
                .ok_or_else(|| anyhow!("worker {} has no stream", self.id))?;
            if let Err(err) = write_request(stream, request).await {
                self.stream = None;
                return Err(
                    err.context("IPC write failed; not retrying (unknown dispatch outcome)")
                );
            }
        }

        let response = match read_response(
            self.stream
                .as_mut()
                .ok_or_else(|| anyhow!("worker {} has no stream", self.id))?,
        )
        .await
        {
            Ok(r) => r,
            Err(err) => {
                self.stream = None;
                return Err(err);
            }
        };

        self.requests_handled = self.requests_handled.saturating_add(1);
        Ok(response)
    }

    /// Signal without dropping `Child` (kept for [`force_kill_and_reap`]).
    pub fn force_kill(&mut self) {
        self.stream = None;
        // Keep forked_pid while warm-fork is unresolved — remote Abort still needs it.
        if !self.fork_resolving {
            self.forked_pid = None;
        }
        if let Some(child) = self.child.as_mut() {
            let _ = child.start_kill();
        }
        let Some(gen) = self.registration else {
            // No registry token: only Child / forked ownership remains.
            return;
        };
        match self.processes.force_kill_registered(self.id, gen) {
            KillOutcome::Kept { reason, pid, .. } => {
                self.registration = Some(gen);
                self.quarantined = true;
                warn!(
                    worker = self.id,
                    pid,
                    generation = gen,
                    %reason,
                    "registry force-kill incomplete; quarantined"
                );
            }
            KillOutcome::Stale { observed, expected } => {
                warn!(
                    worker = self.id,
                    observed, expected, "stale generation on force-kill; dropping local token"
                );
                self.registration = None;
            }
            KillOutcome::Sent { .. } | KillOutcome::Gone { .. } | KillOutcome::Empty => {
                if matches!(
                    self.processes.get_generation(self.id),
                    Some(g) if g == gen
                ) {
                    self.registration = Some(gen);
                } else {
                    self.registration = None;
                }
            }
        }
    }

    /// Signal (if needed) and wait for process exit before clearing registration.
    pub async fn force_kill_and_reap(&mut self) -> Result<()> {
        self.force_kill();
        // Authoritative reap for cold-spawned workers.
        if let Err(err) = self.wait_child_exit(Duration::from_secs(2)).await {
            self.quarantined = true;
            warn!(worker = self.id, %err, "child unreaped; quarantined");
            return Err(err);
        }
        let Some(gen) = self.registration else {
            if self.release_without_identity
                && self.forked_pid.is_none()
                && self.remote_terminal.is_none()
            {
                self.clear_failed_attach();
                #[cfg(unix)]
                {
                    let _ = std::fs::remove_file(&self.sock_path);
                }
                return Ok(());
            }
            // Unresolved warm-fork / quarantine without registry: never pretend clean.
            if self.fork_resolving || self.quarantined || self.forked_pid.is_some() {
                self.quarantined = true;
                self.fork_resolving = true;
                return Err(anyhow!(
                    "worker {} unresolved fork/quarantine without registry; refusing Empty",
                    self.id
                ));
            }
            self.quarantined = false;
            #[cfg(unix)]
            {
                let _ = std::fs::remove_file(&self.sock_path);
            }
            return Ok(());
        };
        // Secondary: wait until registry reports not-alive, then clear.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while self.processes.is_alive(self.id, gen) {
            if tokio::time::Instant::now() >= deadline {
                self.quarantined = true;
                warn!(
                    worker = self.id,
                    generation = gen,
                    "registry still alive after child wait; quarantined"
                );
                return Err(anyhow!(
                    "worker {} generation {gen} unreaped after SIGKILL",
                    self.id
                ));
            }
            sleep(Duration::from_millis(20)).await;
        }
        self.processes.clear_if_generation(self.id, gen);
        self.registration = None;
        // Local registry gone is NOT proof warm-fork remote op is terminal.
        if self.fork_resolving {
            self.quarantined = true;
            return Err(anyhow!(
                "worker {} registry cleared but fork still resolving (op={:?}); refusing Empty",
                self.id,
                self.fork_op
            ));
        }
        self.quarantined = false;
        self.forked_pid = None;
        #[cfg(unix)]
        {
            let _ = std::fs::remove_file(&self.sock_path);
        }
        Ok(())
    }

    /// Graceful control frame on the **existing** stream only — never spawn.
    ///
    /// Writes shutdown, waits a grace window for voluntary exit, then SIGKILL
    /// and reap. Returns Err when the process remains unreaped (quarantine).
    pub async fn shutdown(&mut self) -> Result<()> {
        if let Some(stream) = self.stream.as_mut() {
            let frame = RequestFrame::shutdown();
            let _ = timeout(Duration::from_millis(200), write_frame(stream, &frame)).await;
        }
        let grace_deadline = tokio::time::Instant::now() + Duration::from_millis(200);
        while self.is_alive() && tokio::time::Instant::now() < grace_deadline {
            sleep(Duration::from_millis(20)).await;
        }
        if self.is_alive() || self.owns_process() {
            self.force_kill_and_reap().await?;
        }
        info!(worker = self.id, "worker shut down");
        Ok(())
    }

    /// Force restart: shutdown then start (start respects spawn gate).
    #[allow(dead_code)] // supervisor path uses pool::restart_worker
    pub async fn restart(&mut self) -> Result<()> {
        warn!(worker = self.id, "restarting worker");
        self.shutdown().await?;
        self.start().await
    }

    /// True when a failed kill left a registration that blocks restart.
    pub fn is_quarantined(&self) -> bool {
        self.quarantined
    }

    /// True when the OS process has exited / is unregistered.
    pub fn has_exited(&mut self) -> bool {
        !self.is_alive()
    }

    /// Liveness via Child.try_wait and/or registry pidfd — never bare kill(pid,0).
    pub fn is_alive(&mut self) -> bool {
        if let Some(child) = self.child.as_mut() {
            match child.try_wait() {
                Ok(Some(_)) => {
                    self.child = None;
                    return false;
                }
                Ok(None) => return true,
                Err(_) => {}
            }
        }
        if let Some(gen) = self.registration {
            return self.processes.is_alive(self.id, gen);
        }
        false
    }

    /// RSS of the worker process in MiB, via `/proc` then sysinfo.
    /// Samples only when the registered generation still owns the process.
    pub fn rss_mb(&self) -> Option<u64> {
        let gen = self.registration?;
        if !self.processes.is_alive(self.id, gen) {
            return None;
        }
        let pid = self.processes.get_pid(self.id)?;
        if let Some(mb) = rss_mb_from_proc(pid) {
            return Some(mb);
        }
        rss_mb_from_sysinfo(pid)
    }

    /// Refresh the cached RSS sample (call from the background monitor only).
    pub fn refresh_rss_cache(&mut self) {
        self.cached_rss_mb = self.rss_mb();
    }

    pub fn needs_recycle(&self, memory_limit_mb: u64, max_requests: u64) -> bool {
        if max_requests > 0 {
            // Small per-slot jitter so workers do not all recycle on the same request.
            let jitter = if max_requests > 10 {
                (self.id as u64) % (max_requests / 10).max(1)
            } else {
                0
            };
            let threshold = max_requests.saturating_sub(jitter).max(1);
            if self.requests_handled >= threshold {
                return true;
            }
        }
        if memory_limit_mb > 0 {
            if let Some(rss) = self.cached_rss_mb {
                if rss >= memory_limit_mb {
                    return true;
                }
            }
        }
        false
    }
}

fn rss_mb_from_proc(pid: u32) -> Option<u64> {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            let kb: u64 = rest.split_whitespace().next()?.parse().ok()?;
            return Some(kb / 1024);
        }
    }
    None
}

fn rss_mb_from_sysinfo(pid: u32) -> Option<u64> {
    let mut sys = System::new();
    sys.refresh_processes(ProcessesToUpdate::Some(&[Pid::from_u32(pid)]), true);
    let proc = sys.process(Pid::from_u32(pid))?;
    Some(proc.memory() / 1024 / 1024)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::process::{ProcessRegistry, SpawnGate};
    use std::path::PathBuf;

    fn dummy_worker() -> Worker {
        Worker::new(
            0,
            Path::new("/tmp"),
            PathBuf::from("php"),
            PathBuf::from("worker.php"),
            PathBuf::from("/tmp"),
            "worker",
            Arc::new(ProcessRegistry::new(1)),
            SpawnGate::new(),
        )
    }

    #[test]
    fn quarantine_without_identity_does_not_own_process() {
        let mut w = dummy_worker();
        w.quarantine_failed_attach(Some("op-unknown"));
        assert!(w.is_quarantined());
        assert!(w.owns_process(), "live-donor Unknown still owns the in-flight fork");
        assert!(!w.quarantine_holds_no_identity());

        w.quarantine_donor_dead_unresolved(Some("op-dead"));
        assert!(w.is_quarantined());
        assert!(!w.owns_process());
        assert!(w.quarantine_holds_no_identity());
        w.clear_failed_attach();
        assert!(!w.is_quarantined());
        assert!(!w.quarantine_holds_no_identity());
    }
}
