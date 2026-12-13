use crate::config::Config;
use crate::donor::{start_worker, DonorHandle};
use crate::ipc_timing::{self, Stage};
use crate::process::{ProcessRegistry, SpawnGate};
use crate::worker::Worker;
use anyhow::{anyhow, Result};
use rearm_protocol::{RequestFrame, ResponseFrame};
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use sysinfo::{get_current_pid, Pid, ProcessesToUpdate, System};
use tokio::sync::{oneshot, Mutex, Notify};
use tokio::time::{interval, timeout, Duration, Instant};
use tracing::{error, info, warn};

/// Snapshot of one worker pool (PHP processes only; no rearm-server RSS/CPU).
#[derive(Debug, Clone)]
pub struct PoolMetrics {
    pub workers_min: usize,
    pub workers_max: usize,
    pub started: usize,
    pub busy: usize,
    pub idle: usize,
    pub waiters: usize,
    pub scale_ups: u64,
    pub scale_downs: u64,
    pub workers: Vec<WorkerMetric>,
    /// Sum of started PHP worker RSS (MiB).
    pub rss_mb_total: u64,
    /// PIDs of started PHP workers (for host CPU sample at PoolSet level).
    pub pids: Vec<Pid>,
}

#[derive(Debug, Clone)]
pub struct WorkerMetric {
    pub id: usize,
    pub pid: Option<u32>,
    pub rss_mb: Option<u64>,
    pub requests: u64,
    pub state: &'static str,
}

/// Pool of persistent PHP workers with acquire/release and elastic scale.
#[derive(Clone)]
pub struct WorkerPool {
    inner: Arc<PoolInner>,
}

/// Schedulability of one worker slot. `Ready` membership in the free queue is 1:1.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SlotState {
    Empty,
    Starting,
    Ready,
    Busy,
    /// In-request recycle/recovery while a lease is still held (not schedulable).
    Recovering,
    Quarantined,
}

impl SlotState {
    fn as_metric(self) -> &'static str {
        match self {
            Self::Empty => "empty",
            Self::Starting => "starting",
            Self::Ready => "ready",
            Self::Busy => "busy",
            Self::Recovering => "recovering",
            Self::Quarantined => "quarantined",
        }
    }

    fn occupies_capacity(self) -> bool {
        !matches!(self, Self::Empty)
    }
}

/// Linearizable scheduler core: slot state, ready queue, and lease generations.
#[derive(Debug)]
struct SchedCore {
    slots: Vec<SlotState>,
    free: VecDeque<usize>,
    idle_since: Vec<Option<Instant>>,
    /// Bumped on each Ready publish; leases carry the generation they acquired.
    gens: Vec<u64>,
}

impl SchedCore {
    fn new(max: usize) -> Self {
        Self {
            slots: vec![SlotState::Empty; max],
            free: VecDeque::with_capacity(max),
            idle_since: vec![None; max],
            gens: vec![0; max],
        }
    }

    fn occupied_count(&self) -> usize {
        self.slots.iter().filter(|s| s.occupies_capacity()).count()
    }

    fn ready_count(&self) -> usize {
        self.slots
            .iter()
            .filter(|s| matches!(s, SlotState::Ready))
            .count()
    }

    fn state(&self, id: usize) -> SlotState {
        self.slots.get(id).copied().unwrap_or(SlotState::Empty)
    }

    fn gen(&self, id: usize) -> u64 {
        self.gens.get(id).copied().unwrap_or(0)
    }

    fn remove_from_free(&mut self, id: usize) {
        self.free.retain(|&x| x != id);
    }

    /// Reserve Empty → Starting for scale-up / warm boot.
    fn reserve_empty(&mut self, want: usize) -> Vec<usize> {
        if want == 0 {
            return Vec::new();
        }
        let mut ids = Vec::new();
        for (i, state) in self.slots.iter_mut().enumerate() {
            if *state == SlotState::Empty {
                *state = SlotState::Starting;
                self.idle_since[i] = None;
                ids.push(i);
                if ids.len() >= want {
                    break;
                }
            }
        }
        ids
    }

    /// Mark slot Starting (boot already reserved or recycle under lease).
    fn mark_starting(&mut self, id: usize) {
        if let Some(slot) = self.slots.get_mut(id) {
            *slot = SlotState::Starting;
        }
        self.remove_from_free(id);
        if let Some(since) = self.idle_since.get_mut(id) {
            *since = None;
        }
    }

    /// Reserve Ready → Starting for monitor recycle/restart. Removes from free.
    fn reserve_ready(&mut self, id: usize) -> bool {
        if self.state(id) != SlotState::Ready {
            return false;
        }
        self.mark_starting(id);
        true
    }

    /// Undo a monitor reserve when no restart is needed (no generation bump).
    fn restore_ready(&mut self, id: usize) {
        if self.state(id) != SlotState::Starting {
            return;
        }
        if let Some(slot) = self.slots.get_mut(id) {
            *slot = SlotState::Ready;
        }
        self.park_ready(id);
    }

    /// Busy → Recovering for in-request recovery / recycle (lease still held).
    /// Requires matching lease generation; never accepts Ready (would race monitor).
    fn begin_recovery(&mut self, id: usize, lease_gen: u64) -> bool {
        if self.gen(id) != lease_gen {
            return false;
        }
        if self.state(id) != SlotState::Busy {
            return false;
        }
        if let Some(slot) = self.slots.get_mut(id) {
            *slot = SlotState::Recovering;
        }
        self.remove_from_free(id);
        if let Some(since) = self.idle_since.get_mut(id) {
            *since = None;
        }
        true
    }

    /// Recovering → Busy after successful restart under the same lease.
    fn complete_recovery(&mut self, id: usize, lease_gen: u64) -> bool {
        if self.gen(id) != lease_gen || self.state(id) != SlotState::Recovering {
            return false;
        }
        if let Some(slot) = self.slots.get_mut(id) {
            *slot = SlotState::Busy;
        }
        self.remove_from_free(id);
        true
    }

    /// Starting → Ready and enqueue exactly once. Bumps generation for new idle identity.
    fn publish_ready(&mut self, id: usize) -> u64 {
        if let Some(g) = self.gens.get_mut(id) {
            *g = g.wrapping_add(1);
        }
        if let Some(slot) = self.slots.get_mut(id) {
            *slot = SlotState::Ready;
        }
        self.remove_from_free(id);
        if let Some(since) = self.idle_since.get_mut(id) {
            *since = Some(Instant::now());
        }
        let gen = self.gen(id);
        if !self.free.iter().any(|&x| x == id) {
            self.free.push_back(id);
        }
        gen
    }

    fn set_quarantined(&mut self, id: usize) {
        if let Some(slot) = self.slots.get_mut(id) {
            *slot = SlotState::Quarantined;
        }
        self.remove_from_free(id);
        if let Some(since) = self.idle_since.get_mut(id) {
            *since = None;
        }
    }

    fn set_empty(&mut self, id: usize) {
        if let Some(slot) = self.slots.get_mut(id) {
            *slot = SlotState::Empty;
        }
        self.remove_from_free(id);
        if let Some(since) = self.idle_since.get_mut(id) {
            *since = None;
        }
    }

    /// Pop a Ready worker: Ready → Busy. Skips stale free entries.
    fn try_lease(&mut self) -> Option<(usize, u64)> {
        while let Some(id) = self.free.pop_front() {
            if self.state(id) != SlotState::Ready {
                continue;
            }
            if let Some(slot) = self.slots.get_mut(id) {
                *slot = SlotState::Busy;
            }
            if let Some(since) = self.idle_since.get_mut(id) {
                *since = None;
            }
            return Some((id, self.gen(id)));
        }
        None
    }

    /// Convert Ready → Busy for handoff of a known id (must not be parked twice).
    fn take_ready(&mut self, id: usize) -> Option<u64> {
        if self.state(id) != SlotState::Ready {
            return None;
        }
        self.remove_from_free(id);
        if let Some(slot) = self.slots.get_mut(id) {
            *slot = SlotState::Busy;
        }
        if let Some(since) = self.idle_since.get_mut(id) {
            *since = None;
        }
        Some(self.gen(id))
    }

    /// Ensure Ready id is parked exactly once.
    fn park_ready(&mut self, id: usize) {
        if self.state(id) != SlotState::Ready {
            return;
        }
        if !self.free.iter().any(|&x| x == id) {
            if let Some(since) = self.idle_since.get_mut(id) {
                *since = Some(Instant::now());
            }
            self.free.push_back(id);
        }
    }

    /// Lease drop: only re-enter free when still Busy for this generation.
    fn release_lease(&mut self, id: usize, gen: u64) -> bool {
        if self.gen(id) != gen {
            return false;
        }
        match self.state(id) {
            SlotState::Busy => {
                if let Some(slot) = self.slots.get_mut(id) {
                    *slot = SlotState::Ready;
                }
                true
            }
            // Recovering must finish before Drop; do not park mid-recovery.
            SlotState::Recovering
            | SlotState::Ready
            | SlotState::Starting
            | SlotState::Empty
            | SlotState::Quarantined => false,
        }
    }

    /// Pick idle victims for scale-down (Ready + idle long enough). Removes from free.
    fn take_scale_down_victims(
        &mut self,
        min_workers: usize,
        batch: usize,
        idle_for: Duration,
    ) -> Vec<usize> {
        let mut victims = Vec::new();
        let mut kept = VecDeque::new();
        while let Some(id) = self.free.pop_front() {
            if self.state(id) != SlotState::Ready {
                continue;
            }
            let eligible = self.occupied_count() - victims.len() > min_workers
                && victims.len() < batch
                && self
                    .idle_since
                    .get(id)
                    .and_then(|t| *t)
                    .is_some_and(|t| t.elapsed() >= idle_for);
            if eligible {
                self.mark_starting(id);
                victims.push(id);
            } else {
                kept.push_back(id);
            }
        }
        self.free = kept;
        victims
    }
}

/// Outcome of shutting down one pool.
#[derive(Debug, Default, Clone)]
pub struct ShutdownReport {
    pub cleaned: usize,
    pub unreaped: Vec<usize>,
    pub failed: Vec<usize>,
}

impl ShutdownReport {
    pub fn is_clean(&self) -> bool {
        self.unreaped.is_empty() && self.failed.is_empty()
    }

    fn merge(&mut self, other: ShutdownReport) {
        self.cleaned += other.cleaned;
        self.unreaped.extend(other.unreaped);
        self.failed.extend(other.failed);
    }
}

/// FIFO waiter: oldest request gets the next free / scaled worker.
struct WaitEntry {
    alive: Arc<std::sync::atomic::AtomicBool>,
    tx: oneshot::Sender<WorkerLease>,
}

/// RAII lease: always returns the worker slot to the pool unless disarmed.
struct WorkerLease {
    id: Option<usize>,
    gen: u64,
    inner: Arc<PoolInner>,
}

impl WorkerLease {
    fn new(id: usize, gen: u64, inner: Arc<PoolInner>) -> Self {
        Self {
            id: Some(id),
            gen,
            inner,
        }
    }

    fn id(&self) -> usize {
        self.id.expect("WorkerLease used after drop")
    }

    fn gen(&self) -> u64 {
        self.gen
    }

    /// Disarm RAII release and return the worker id (for iterative handoff).
    fn take_id(mut self) -> usize {
        self.id.take().expect("WorkerLease used after drop")
    }
}

impl Drop for WorkerLease {
    fn drop(&mut self) {
        if let Some(id) = self.id.take() {
            self.inner.release(id, self.gen);
        }
    }
}

struct PoolInner {
    /// Socket / log name (`worker` or `long`).
    name: String,
    /// Shared warm PHP donor for fork scale-up (process-wide).
    donor: Option<DonorHandle>,
    slots: Vec<Mutex<Worker>>,
    /// Oldest-first queue of tasks waiting for a worker.
    wait_q: StdMutex<VecDeque<WaitEntry>>,
    /// Slot state + ready queue + lease generations (one lock).
    sched: StdMutex<SchedCore>,
    waiters: AtomicUsize,
    busy: AtomicUsize,
    scale_ups: AtomicU64,
    scale_downs: AtomicU64,
    last_scale_up: StdMutex<Option<Instant>>,
    /// When waiters first crossed the scale-up threshold with an empty free list.
    queue_pressure_since: StdMutex<Option<Instant>>,
    min_workers: usize,
    max_workers: usize,
    scale_up_waiters: usize,
    scale_up_queue: Duration,
    scale_up_cooldown: Duration,
    scale_up_batch: usize,
    scale_down_idle: Duration,
    /// No scale-down until this long after the last scale-up burst.
    scale_down_grace: Duration,
    scale_down_batch: usize,
    memory_limit_mb: u64,
    max_requests: u64,
    /// Max waiters in `wait_q` (0 = unlimited).
    max_pending: usize,
    /// Wakes waiters / scale controller when free list or waiter pressure changes.
    wake: Notify,
    /// Shared drain / spawn authorization (also held by every Worker).
    spawn_gate: Arc<SpawnGate>,
    /// Single process-identity registry for force-kill (outside worker IPC mutex).
    processes: Arc<ProcessRegistry>,
}

impl PoolInner {
    fn started_count(&self) -> usize {
        self.sched
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .occupied_count()
    }

    fn slot_state(&self, id: usize) -> SlotState {
        self.sched
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .state(id)
    }

    /// Apply Empty vs Quarantined from worker ownership after a failed/finished op.
    fn apply_worker_outcome(&self, id: usize, worker: &Worker) {
        let mut sched = self.sched.lock().unwrap_or_else(|e| e.into_inner());
        if worker.is_quarantined() || worker.owns_process() {
            sched.set_quarantined(id);
        } else {
            sched.set_empty(id);
        }
    }

    /// Deliver a supervisor terminal fork proof to this pool's matching slot.
    async fn apply_abandoned_fork(
        self: &Arc<Self>,
        slot_key: &str,
        gen: u64,
        op: &str,
        outcome: crate::donor::ForkOutcome,
    ) -> crate::donor::ApplyResult {
        use crate::donor::ApplyResult;
        let expected = format!("{}:", self.name);
        let Some(id_str) = slot_key.strip_prefix(&expected) else {
            return ApplyResult::NotMyPool;
        };
        let Ok(id) = id_str.parse::<usize>() else {
            return ApplyResult::NotMyPool;
        };
        if id >= self.slots.len() {
            return ApplyResult::OwnerMissing;
        }
        let mut worker = self.slots[id].lock().await;
        // Unknown / DonorDeadUnresolved: quarantine only — no invented Empty.
        // LocalReapRequired: must reach pidfd/Child reap (not gated on cold fallback).
        // Remote proofs (AbortedReaped/NeverCreated): empty-slot clear or local reap.
        if !outcome.allows_cold_fallback() && !outcome.requires_local_reap() {
            if worker.start_generation != gen {
                return ApplyResult::StaleGeneration;
            }
            if worker.fork_op() != Some(op) {
                return ApplyResult::StaleGeneration;
            }
            if matches!(outcome, crate::donor::ForkOutcome::DonorDeadUnresolved) {
                worker.quarantine_donor_dead_unresolved(Some(op));
            } else {
                worker.quarantine_failed_attach(Some(op));
            }
            self.apply_worker_outcome(id, &worker);
            return ApplyResult::Retry;
        }

        match worker.begin_remote_terminal_cleanup(op, gen, outcome) {
            ApplyResult::StaleGeneration => return ApplyResult::StaleGeneration,
            ApplyResult::OwnerMissing | ApplyResult::NotMyPool => {
                return ApplyResult::OwnerMissing;
            }
            ApplyResult::AlreadyApplied => {
                self.apply_worker_outcome(id, &worker);
                self.signal_wake();
                return ApplyResult::AlreadyApplied;
            }
            ApplyResult::Applied | ApplyResult::Retry => {}
        }

        // Scheduler must not observe Empty until local cleanup finishes.
        self.apply_worker_outcome(id, &worker);

        let result = match worker.finish_remote_terminal_cleanup(op).await {
            Ok(r) => r,
            Err(err) => {
                warn!(
                    pool = %self.name,
                    worker = id,
                    %op,
                    %err,
                    "abandoned fork terminal but local kill incomplete"
                );
                self.apply_worker_outcome(id, &worker);
                self.signal_wake();
                return ApplyResult::Retry;
            }
        };
        self.apply_worker_outcome(id, &worker);
        if result.capacity_restored() {
            self.signal_wake();
            info!(
                pool = %self.name,
                worker = id,
                %op,
                ?outcome,
                ?result,
                "abandoned fork proof applied; slot ownership cleared"
            );
        }
        result
    }

    /// Publish Ready only when the spawn gate still allows scheduling.
    /// Enqueues into free; caller must `handoff_or_park` exactly once.
    /// Gate is re-checked under the sched lock to close the drain race.
    fn try_publish_ready(&self, id: usize) -> bool {
        let mut sched = self.sched.lock().unwrap_or_else(|e| e.into_inner());
        if !self.spawn_gate.may_spawn() {
            return false;
        }
        sched.publish_ready(id);
        true
    }

    /// Recovering → Busy under an active lease after successful restart.
    fn complete_recovery_under_lease(&self, id: usize, lease_gen: u64) -> bool {
        let mut sched = self.sched.lock().unwrap_or_else(|e| e.into_inner());
        if !self.spawn_gate.may_spawn() {
            return false;
        }
        sched.complete_recovery(id, lease_gen)
    }

    fn signal_wake(&self) {
        // Scale / pressure signals: wake one waiter or the controller loop.
        self.wake.notify_one();
    }

    fn prune_dead_waiters(&self) {
        let mut q = self.wait_q.lock().unwrap_or_else(|e| e.into_inner());
        q.retain(|e| e.alive.load(Ordering::Relaxed));
    }

    /// Give `id` to the oldest live waiter as a lease, or park it in `free`.
    /// Cancelled receivers are handled iteratively (no Drop→release recursion).
    ///
    /// Lock order: `wait_q` then `sched` — held together for pop+take so a
    /// newcomer cannot cut FIFO between the two steps.
    fn handoff_or_park(self: &Arc<Self>, mut id: usize) {
        loop {
            let (entry, gen) = {
                let mut q = self.wait_q.lock().unwrap_or_else(|e| e.into_inner());
                let mut sched = self.sched.lock().unwrap_or_else(|e| e.into_inner());
                if self.spawn_gate.is_draining() {
                    sched.park_ready(id);
                    return;
                }
                // Skip dead waiters under both locks.
                let entry = loop {
                    match q.pop_front() {
                        Some(e) if e.alive.load(Ordering::Relaxed) => break Some(e),
                        Some(_) => continue,
                        None => break None,
                    }
                };
                let Some(entry) = entry else {
                    sched.park_ready(id);
                    drop(sched);
                    drop(q);
                    self.wake.notify_one();
                    return;
                };
                match sched.take_ready(id) {
                    Some(gen) => (entry, gen),
                    None => {
                        q.push_front(entry);
                        return;
                    }
                }
            };
            self.busy.fetch_add(1, Ordering::Relaxed);
            let lease = WorkerLease::new(id, gen, Arc::clone(self));
            match entry.tx.send(lease) {
                Ok(()) => return,
                Err(failed) => {
                    id = failed.take_id();
                    self.busy.fetch_sub(1, Ordering::Relaxed);
                    // Retry the same id with the next waiter.
                }
            }
        }
    }

    fn release(self: &Arc<Self>, id: usize, gen: u64) {
        self.busy.fetch_sub(1, Ordering::Relaxed);
        let should_park = {
            let mut sched = self.sched.lock().unwrap_or_else(|e| e.into_inner());
            sched.release_lease(id, gen)
        };
        if should_park {
            self.handoff_or_park(id);
        }
    }

    fn revert_lease_to_ready(&self, id: usize, gen: u64) {
        let mut sched = self.sched.lock().unwrap_or_else(|e| e.into_inner());
        if sched.gen(id) == gen && sched.state(id) == SlotState::Busy {
            if let Some(slot) = sched.slots.get_mut(id) {
                *slot = SlotState::Ready;
            }
            sched.park_ready(id);
        }
    }

    /// Move parked workers to FIFO waiters if any.
    fn dispatch_free_to_waiters(self: &Arc<Self>) {
        if self.spawn_gate.is_draining() {
            return;
        }
        loop {
            let has_waiter = {
                let q = self.wait_q.lock().unwrap_or_else(|e| e.into_inner());
                q.iter().any(|e| e.alive.load(Ordering::Relaxed))
            };
            if !has_waiter {
                return;
            }
            let leased = {
                let mut sched = self.sched.lock().unwrap_or_else(|e| e.into_inner());
                sched.try_lease()
            };
            let Some((id, gen)) = leased else {
                return;
            };
            let entry = {
                let mut q = self.wait_q.lock().unwrap_or_else(|e| e.into_inner());
                q.pop_front()
            };
            let Some(entry) = entry else {
                self.revert_lease_to_ready(id, gen);
                return;
            };
            if !entry.alive.load(Ordering::Relaxed) {
                self.revert_lease_to_ready(id, gen);
                continue;
            }
            self.busy.fetch_add(1, Ordering::Relaxed);
            let lease = WorkerLease::new(id, gen, Arc::clone(self));
            match entry.tx.send(lease) {
                Ok(()) => {}
                Err(failed) => {
                    // Release via Drop would handoff; take id and continue loop.
                    let _ = failed.take_id();
                    self.busy.fetch_sub(1, Ordering::Relaxed);
                    self.revert_lease_to_ready(id, gen);
                }
            }
        }
    }

    fn clear_queue_pressure(&self) {
        let mut since = self
            .queue_pressure_since
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *since = None;
    }

    /// Sustained backlog: enough waiters for long enough, plus burst cooldown.
    fn can_scale_up(&self, waiting: usize) -> bool {
        if self.started_count() >= self.max_workers {
            self.clear_queue_pressure();
            return false;
        }
        if waiting < self.scale_up_waiters {
            self.clear_queue_pressure();
            return false;
        }

        let now = Instant::now();
        {
            let mut since = self
                .queue_pressure_since
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            match *since {
                None => {
                    *since = Some(now);
                    return false;
                }
                Some(t) if now.duration_since(t) < self.scale_up_queue => {
                    return false;
                }
                Some(_) => {}
            }
        }

        let last = self.last_scale_up.lock().unwrap_or_else(|e| e.into_inner());
        !matches!(*last, Some(t) if t.elapsed() < self.scale_up_cooldown)
    }

    /// Reserve and start up to `want` empty workers in parallel.
    /// Returns successfully started ids (may be fewer than want).
    async fn scale_up_burst(self: &Arc<Self>, want: usize) -> Vec<usize> {
        if !self.spawn_gate.may_spawn() {
            return Vec::new();
        }
        let want = want.max(1).min(self.scale_up_batch);
        let ids: Vec<usize> = {
            let mut sched = self.sched.lock().unwrap_or_else(|e| e.into_inner());
            sched.reserve_empty(want)
        };

        if ids.is_empty() {
            return Vec::new();
        }

        {
            let mut last = self.last_scale_up.lock().unwrap_or_else(|e| e.into_inner());
            *last = Some(Instant::now());
        }

        let mut join = Vec::with_capacity(ids.len());
        let mut pending: std::collections::HashSet<usize> = ids.iter().copied().collect();
        for id in ids {
            let inner = Arc::clone(self);
            join.push(tokio::spawn(async move {
                let start_result = {
                    let mut worker = inner.slots[id].lock().await;
                    if worker.owns_process() {
                        Err(anyhow!("scale_up refused: slot {id} still owns a process"))
                    } else {
                        // New start incarnation for pending fork / stale ACK isolation.
                        worker.start_generation = worker.start_generation.wrapping_add(1);
                        start_worker(&mut worker, &inner.donor).await
                    }
                };
                match start_result {
                    Ok(()) => {
                        if !inner.try_publish_ready(id) {
                            // Drain began after spawn — tear down, do not publish Ready.
                            let mut worker = inner.slots[id].lock().await;
                            let _ = worker.shutdown().await;
                            inner.apply_worker_outcome(id, &worker);
                            return (id, false);
                        }
                        inner.scale_ups.fetch_add(1, Ordering::Relaxed);
                        info!(
                            pool = %inner.name,
                            worker = id,
                            started = inner.started_count(),
                            max = inner.max_workers,
                            via_fork = inner
                                .donor
                                .as_ref()
                                .is_some_and(|d| d.is_effective() && d.fork_ops() > 0),
                            "scale_up: started PHP worker"
                        );
                        (id, true)
                    }
                    Err(err) => {
                        error!(worker = id, %err, "scale_up: worker start failed");
                        let worker = inner.slots[id].lock().await;
                        inner.apply_worker_outcome(id, &worker);
                        (id, false)
                    }
                }
            }));
        }

        let mut ready = Vec::new();
        for handle in join {
            match handle.await {
                Ok((id, true)) => {
                    pending.remove(&id);
                    ready.push(id);
                }
                Ok((id, false)) => {
                    pending.remove(&id);
                }
                Err(err) => {
                    error!(%err, "scale_up: join failed");
                }
            }
        }
        // Panic/cancel: Starting ids must not stay Starting forever.
        for id in pending {
            let mut sched = self.sched.lock().unwrap_or_else(|e| e.into_inner());
            if sched.state(id) == SlotState::Starting {
                sched.set_quarantined(id);
            }
        }
        ready
    }

    /// Acquire a free (or newly scaled) worker lease — FIFO among waiters.
    /// Returns `Ok(None)` if `cancelled` becomes true while waiting.
    async fn acquire_lease(
        self: &Arc<Self>,
        cancelled: impl Fn() -> bool,
    ) -> Result<Option<WorkerLease>> {
        let deadline = Instant::now() + Duration::from_secs(30);

        if self.spawn_gate.is_draining() {
            return Err(anyhow!("pool draining; refusing new leases"));
        }

        // Fast path: wait_q + sched under nested locks so a newcomer cannot
        // cut in front of a queued waiter (hold wait_q while popping ready).
        {
            let mut q = self.wait_q.lock().unwrap_or_else(|e| e.into_inner());
            q.retain(|e| e.alive.load(Ordering::Relaxed));
            if q.is_empty() {
                let mut sched = self.sched.lock().unwrap_or_else(|e| e.into_inner());
                if let Some((id, gen)) = sched.try_lease() {
                    drop(sched);
                    drop(q);
                    self.clear_queue_pressure();
                    self.busy.fetch_add(1, Ordering::Relaxed);
                    return Ok(Some(WorkerLease::new(id, gen, Arc::clone(self))));
                }
            }
        }

        if cancelled() {
            return Ok(None);
        }

        let (tx, rx) = oneshot::channel();
        let alive = Arc::new(std::sync::atomic::AtomicBool::new(true));
        {
            let mut q = self.wait_q.lock().unwrap_or_else(|e| e.into_inner());
            q.retain(|e| e.alive.load(Ordering::Relaxed));
            if self.max_pending > 0 && q.len() >= self.max_pending {
                return Err(anyhow!("too many pending requests (queue full)"));
            }
            q.push_back(WaitEntry {
                alive: Arc::clone(&alive),
                tx,
            });
        }
        self.waiters.fetch_add(1, Ordering::Relaxed);
        let _guard = WaitersGuard {
            waiters: &self.waiters,
        };

        // A release may have raced; drain free → FIFO. Wake scale controller.
        self.dispatch_free_to_waiters();
        self.signal_wake();

        let mut rx = rx;
        loop {
            if self.spawn_gate.is_draining() {
                alive.store(false, Ordering::Relaxed);
                match rx.try_recv() {
                    Ok(lease) => drop(lease),
                    Err(_) => self.prune_dead_waiters(),
                }
                return Err(anyhow!("pool draining; refusing new leases"));
            }
            if cancelled() {
                alive.store(false, Ordering::Relaxed);
                // Handoff may have won the race — Drop(lease) returns the slot.
                match rx.try_recv() {
                    Ok(lease) => drop(lease),
                    Err(_) => self.prune_dead_waiters(),
                }
                return Ok(None);
            }

            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                alive.store(false, Ordering::Relaxed);
                match rx.try_recv() {
                    Ok(lease) => drop(lease),
                    Err(_) => self.prune_dead_waiters(),
                }
                return Err(anyhow!("timed out waiting for a free PHP worker"));
            }

            // Event-driven: wake on handoff / scale / free-list changes (no 25ms poll).
            tokio::select! {
                biased;
                got = &mut rx => {
                    match got {
                        Ok(lease) => {
                            self.clear_queue_pressure();
                            return Ok(Some(lease));
                        }
                        Err(_) => {
                            alive.store(false, Ordering::Relaxed);
                            self.prune_dead_waiters();
                            return Ok(None);
                        }
                    }
                }
                _ = self.wake.notified() => {
                    self.dispatch_free_to_waiters();
                }
                _ = tokio::time::sleep(left.min(Duration::from_secs(1))) => {
                    // Deadline progress only; scaling is handled by the controller.
                    self.dispatch_free_to_waiters();
                }
            }
        }
    }

    /// Shut down up to `batch` idle workers above min that have been idle long enough.
    async fn scale_down_idle_workers(self: &Arc<Self>) {
        if self.started_count() <= self.min_workers {
            return;
        }

        // Never shrink while requests are queued — that amplifies backlog.
        if self.waiters.load(Ordering::Relaxed) > 0 {
            return;
        }

        // Anti-churn: keep the burst warm through short quiet gaps (bench drains, bursts).
        if !self.scale_down_grace.is_zero() {
            let last = self.last_scale_up.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(t) = *last {
                if t.elapsed() < self.scale_down_grace {
                    return;
                }
            }
        }

        let victims: Vec<usize> = {
            let mut sched = self.sched.lock().unwrap_or_else(|e| e.into_inner());
            sched.take_scale_down_victims(
                self.min_workers,
                self.scale_down_batch,
                self.scale_down_idle,
            )
        };

        for id in victims {
            let mut worker = self.slots[id].lock().await;
            let emptied = match worker.shutdown().await {
                Ok(()) if !worker.owns_process() && !worker.is_quarantined() => {
                    self.sched
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .set_empty(id);
                    true
                }
                Ok(()) | Err(_) => {
                    warn!(
                        worker = id,
                        quarantined = worker.is_quarantined(),
                        owns = worker.owns_process(),
                        "scale_down incomplete; quarantining slot"
                    );
                    self.sched
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .set_quarantined(id);
                    false
                }
            };
            if emptied {
                self.scale_downs.fetch_add(1, Ordering::Relaxed);
                info!(
                    pool = %self.name,
                    worker = id,
                    started = self.started_count(),
                    min = self.min_workers,
                    "scale_down: stopped idle PHP worker"
                );
            }
        }
    }
}

struct WaitersGuard<'a> {
    waiters: &'a AtomicUsize,
}

impl Drop for WaitersGuard<'_> {
    fn drop(&mut self) {
        self.waiters.fetch_sub(1, Ordering::Relaxed);
    }
}

impl WorkerPool {
    /// Single-pool boot (legacy): sockets named `worker-{id}.sock`.
    pub async fn start(config: &Config, donor: Option<DonorHandle>) -> Result<Self> {
        Self::start_named(
            config,
            "worker",
            config.workers_min(),
            config.workers_max_effective(),
            donor,
        )
        .await
    }

    /// Boot a named pool; `sock_prefix` isolates UDS paths across short/long pools.
    pub async fn start_named(
        config: &Config,
        sock_prefix: &str,
        min: usize,
        max: usize,
        donor: Option<DonorHandle>,
    ) -> Result<Self> {
        tokio::fs::create_dir_all(&config.sock_dir).await?;
        tokio::fs::create_dir_all(&config.upload_dir).await?;

        let min = min.max(1);
        let max = max.max(min);
        let processes = Arc::new(ProcessRegistry::new(max));
        let spawn_gate = SpawnGate::new();
        let mut slots = Vec::with_capacity(max);
        let mut sched = SchedCore::new(max);

        for id in 0..max {
            let worker = Worker::new(
                id,
                &config.sock_dir,
                config.php_bin.clone(),
                config.worker_script.clone(),
                config.app_root.clone(),
                sock_prefix,
                Arc::clone(&processes),
                Arc::clone(&spawn_gate),
            );
            slots.push(Mutex::new(worker));
        }

        // Boot warm workers. Donor forks serialize on one mutex (still ≪ cold boot).
        let slots = Arc::new(slots);
        let boot_ids = sched.reserve_empty(min);
        let mut join = Vec::with_capacity(boot_ids.len());
        for id in boot_ids {
            let slots = Arc::clone(&slots);
            let donor = donor.clone();
            join.push(tokio::spawn(async move {
                let start_result = {
                    let mut worker = slots[id].lock().await;
                    worker.start_generation = worker.start_generation.wrapping_add(1);
                    start_worker(&mut worker, &donor).await
                };
                (id, start_result)
            }));
        }

        for handle in join {
            match handle.await {
                Ok((id, Ok(()))) => {
                    sched.publish_ready(id);
                }
                Ok((id, Err(err))) => {
                    warn!(
                        pool = sock_prefix,
                        worker = id,
                        error = %err,
                        "initial worker start failed; monitor will recover"
                    );
                    if let Ok(worker) = slots[id].try_lock() {
                        if worker.is_quarantined() || worker.owns_process() {
                            sched.set_quarantined(id);
                        } else {
                            sched.set_empty(id);
                        }
                    } else {
                        sched.set_quarantined(id);
                    }
                }
                Err(err) => {
                    error!(pool = sock_prefix, %err, "initial worker join failed");
                }
            }
        }

        let slots = Arc::try_unwrap(slots)
            .map_err(|_| anyhow!("worker slots still shared after parallel boot (bug)"))?;

        info!(
            pool = sock_prefix,
            min,
            max,
            fork_scale = donor.is_some(),
            scale_up_waiters = config.scale_up_waiters,
            scale_down_grace_ms = config.scale_down_grace_ms,
            "worker pool ready"
        );

        let pool = Self {
            inner: Arc::new(PoolInner {
                name: sock_prefix.to_string(),
                donor,
                slots,
                wait_q: StdMutex::new(VecDeque::new()),
                sched: StdMutex::new(sched),
                waiters: AtomicUsize::new(0),
                busy: AtomicUsize::new(0),
                scale_ups: AtomicU64::new(0),
                scale_downs: AtomicU64::new(0),
                last_scale_up: StdMutex::new(None),
                queue_pressure_since: StdMutex::new(None),
                min_workers: min,
                max_workers: max,
                scale_up_waiters: config.scale_up_waiters.max(1),
                scale_up_queue: config.scale_up_queue(),
                scale_up_cooldown: config.scale_up_cooldown(),
                scale_up_batch: config.scale_up_batch.max(1),
                scale_down_idle: config.scale_down_idle(),
                scale_down_grace: config.scale_down_grace(),
                scale_down_batch: config.scale_down_batch.max(1),
                memory_limit_mb: config.memory_limit_mb,
                max_requests: config.max_requests,
                max_pending: config.max_pending,
                wake: Notify::new(),
                spawn_gate,
                processes,
            }),
        };

        pool.spawn_monitor();
        pool.spawn_scale_controller();
        Ok(pool)
    }

    /// True when the waiter queue is at `max_pending` (admission before body read).
    pub fn is_admission_saturated(&self) -> bool {
        let max = self.inner.max_pending;
        if max == 0 {
            return false;
        }
        let q = self.inner.wait_q.lock().unwrap_or_else(|e| e.into_inner());
        q.iter().filter(|e| e.alive.load(Ordering::Relaxed)).count() >= max
    }

    /// Forward a request to a free worker and return its response.
    ///
    /// PHP work runs in a detached task. If the HTTP client disconnects we must
    /// NOT kill the PHP process — a cold Laravel boot is expensive. Cancelled
    /// callers drop the oneshot; in-flight work finishes and the slot returns.
    ///
    /// `uploads` move into the PHP task; `req_guard` returns with the response so
    /// the HTTP path can charge egress and hold permits through send/park.
    /// On client cancel, the guard stays in the PHP task until work finishes.
    pub async fn forward(
        &self,
        request: RequestFrame,
        uploads: crate::multipart::UploadCleanup,
        req_guard: crate::admission::RequestGuard,
    ) -> Result<(ResponseFrame, crate::admission::RequestGuard)> {
        let inner = self.inner.clone();
        let (tx, rx) = oneshot::channel();

        tokio::spawn(async move {
            // Drop req_guard only if not returned to HTTP; unlink uploads before
            // releasing the guard so disk permits cover temp files.
            let mut uploads = Some(uploads);
            let mut req_guard = Some(req_guard);

            if tx.is_closed() {
                return;
            }

            let pool_t0 = std::time::Instant::now();
            let lease = match inner.acquire_lease(|| tx.is_closed()).await {
                Ok(Some(lease)) => {
                    ipc_timing::record(
                        Stage::PoolAcquisition,
                        pool_t0.elapsed().as_nanos() as u64,
                    );
                    lease
                }
                Ok(None) => return, // client gone while queued — do not burn a PHP slot
                Err(err) => {
                    let _ = tx.send(Err(err));
                    return;
                }
            };

            if tx.is_closed() {
                return; // Drop(lease) releases
            }

            match run_on_worker(&inner, lease.id(), lease.gen(), request).await {
                Ok((response, recycle)) => {
                    drop(uploads.take()); // unlink while disk permit still held
                    let guard = req_guard
                        .take()
                        .expect("request guard present for successful PHP response");
                    // Deliver response + guard before recycle restart.
                    let _ = tx.send(Ok((response, guard)));
                    if recycle {
                        let id = lease.id();
                        let gen = lease.gen();
                        info!(worker = id, "recycling worker after request");
                        if let Err(err) = recover_slot(&inner, id, gen).await {
                            error!(worker = id, %err, "failed to recycle worker");
                        }
                    }
                }
                Err(err) => {
                    let _ = tx.send(Err(err));
                }
            }
            // Drop(lease); Drop(uploads/req_guard) if still owned (cancel/error).
        });

        match rx.await {
            Ok(result) => result,
            Err(_) => Err(anyhow!("client cancelled before PHP worker responded")),
        }
    }

    pub fn begin_drain(&self) {
        self.inner.spawn_gate.begin_drain();
        self.inner.wake.notify_waiters();
    }

    async fn wait_inflight_starts(&self, deadline: std::time::Instant) {
        self.inner.spawn_gate.wait_inflight(deadline).await;
    }

    pub async fn metrics(&self) -> PoolMetrics {
        let inner = &self.inner;
        let (states, idle) = {
            let sched = inner.sched.lock().unwrap_or_else(|e| e.into_inner());
            (sched.slots.clone(), sched.ready_count())
        };

        let mut workers = Vec::with_capacity(inner.slots.len());
        let mut rss_mb_total = 0u64;
        let mut pids: Vec<Pid> = Vec::new();

        for (id, slot) in inner.slots.iter().enumerate() {
            let slot_st = states.get(id).copied().unwrap_or(SlotState::Empty);
            if !slot_st.occupies_capacity() {
                continue;
            }

            let Ok(worker) = slot.try_lock() else {
                workers.push(WorkerMetric {
                    id,
                    pid: None,
                    rss_mb: None,
                    requests: 0,
                    state: slot_st.as_metric(),
                });
                continue;
            };

            let state = match slot_st {
                SlotState::Quarantined => "quarantined",
                SlotState::Ready => "idle",
                SlotState::Starting => "starting",
                SlotState::Busy | SlotState::Recovering => "busy",
                SlotState::Empty => "empty",
            };

            let pid = worker.pid();
            let rss = worker.rss_mb();
            if let Some(mb) = rss {
                rss_mb_total = rss_mb_total.saturating_add(mb);
            }
            if let Some(p) = pid {
                pids.push(Pid::from_u32(p));
            }

            workers.push(WorkerMetric {
                id,
                pid,
                rss_mb: rss,
                requests: worker.requests_handled,
                state,
            });
        }

        let started = states.iter().filter(|s| s.occupies_capacity()).count();
        let busy = states
            .iter()
            .filter(|s| matches!(s, SlotState::Busy | SlotState::Recovering))
            .count();

        PoolMetrics {
            workers_min: inner.min_workers,
            workers_max: inner.max_workers,
            started,
            busy,
            idle,
            waiters: inner.waiters.load(Ordering::Relaxed),
            scale_ups: inner.scale_ups.load(Ordering::Relaxed),
            scale_downs: inner.scale_downs.load(Ordering::Relaxed),
            workers,
            rss_mb_total,
            pids,
        }
    }

    /// Dedicated scale-up controller — waiters no longer poll can_scale_up every 25ms.
    fn spawn_scale_controller(&self) {
        let inner = self.inner.clone();
        tokio::spawn(async move {
            let tick =
                Duration::from_millis(inner.scale_up_queue.as_millis().clamp(25, 100) as u64);
            loop {
                if inner.spawn_gate.is_draining() {
                    info!(pool = %inner.name, "scale controller stopped (draining)");
                    return;
                }
                // Wake on queue pressure changes; coarse tick covers scale_up_queue delay.
                tokio::select! {
                    _ = inner.wake.notified() => {}
                    _ = tokio::time::sleep(tick) => {}
                }
                if inner.spawn_gate.is_draining() {
                    info!(pool = %inner.name, "scale controller stopped (draining)");
                    return;
                }
                let waiting = inner.waiters.load(Ordering::Relaxed);
                if waiting == 0 {
                    continue;
                }
                if !inner.can_scale_up(waiting) {
                    continue;
                }
                inner.clear_queue_pressure();
                let room = inner.max_workers.saturating_sub(inner.started_count());
                if room == 0 {
                    continue;
                }
                let want = waiting.min(room).min(inner.scale_up_batch).max(1);
                let ready = inner.scale_up_burst(want).await;
                for id in ready {
                    inner.handoff_or_park(id);
                }
            }
        });
    }

    fn spawn_monitor(&self) {
        let inner = self.inner.clone();
        tokio::spawn(async move {
            let mut tick = interval(Duration::from_secs(2));
            loop {
                tick.tick().await;
                if inner.spawn_gate.is_draining() {
                    info!(pool = %inner.name, "monitor stopped (draining)");
                    return;
                }

                if let Some(donor) = &inner.donor {
                    let donor_dead = {
                        let (_, alive, _) = donor.metrics_status().await;
                        !alive || !donor.is_effective()
                    };
                    if donor_dead {
                        match donor.try_recover().await {
                            Ok(true) => {
                                info!(pool = %inner.name, "donor warm capacity recovered");
                            }
                            Ok(false) => {}
                            Err(err) => {
                                warn!(pool = %inner.name, %err, "donor recover attempt failed");
                            }
                        }
                    }
                }

                inner.scale_down_idle_workers().await;

                // Recover warm capacity after failed initial boots.
                if inner.started_count() < inner.min_workers {
                    let want = inner
                        .min_workers
                        .saturating_sub(inner.started_count())
                        .min(inner.scale_up_batch)
                        .max(1);
                    let ready = inner.scale_up_burst(want).await;
                    for id in ready {
                        inner.handoff_or_park(id);
                    }
                    inner.signal_wake();
                }

                let states = inner
                    .sched
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .slots
                    .clone();
                for (id, slot) in inner.slots.iter().enumerate() {
                    let st = states.get(id).copied().unwrap_or(SlotState::Empty);
                    if matches!(
                        st,
                        SlotState::Empty
                            | SlotState::Starting
                            | SlotState::Busy
                            | SlotState::Recovering
                    ) {
                        // Busy/Recovering owned by a lease; Starting is in-flight start.
                        continue;
                    }
                    if st == SlotState::Quarantined {
                        // Retry reap/clear when possible. Identity-less quarantine
                        // (donor-death unresolved, no PID) must Empty so min-workers refill.
                        let Ok(mut worker) = slot.try_lock() else {
                            continue;
                        };
                        if worker.quarantine_holds_no_identity() {
                            worker.clear_failed_attach();
                            inner
                                .sched
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .set_empty(id);
                            inner.signal_wake();
                        } else if !worker.owns_process() {
                            inner
                                .sched
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .set_empty(id);
                            inner.signal_wake();
                        } else if let Ok(()) = worker.force_kill_and_reap().await {
                            inner
                                .sched
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .set_empty(id);
                            inner.signal_wake();
                        }
                        continue;
                    }
                    // Only Ready (idle) slots — reserve atomically before slow work.
                    {
                        let mut sched = inner.sched.lock().unwrap_or_else(|e| e.into_inner());
                        if !sched.reserve_ready(id) {
                            continue;
                        }
                    }
                    let Ok(mut worker) = slot.try_lock() else {
                        // Lost race with acquire — put Ready back.
                        let mut sched = inner.sched.lock().unwrap_or_else(|e| e.into_inner());
                        sched.restore_ready(id);
                        continue;
                    };
                    if worker.has_exited() {
                        warn!(worker = id, "monitor: worker exited; restarting");
                        match restart_worker(&mut worker, &inner.donor, &inner.spawn_gate).await {
                            Ok(()) => {
                                if inner.try_publish_ready(id) {
                                    inner.handoff_or_park(id);
                                } else {
                                    let _ = worker.shutdown().await;
                                    inner.apply_worker_outcome(id, &worker);
                                }
                            }
                            Err(err) => {
                                error!(worker = id, %err, "monitor restart failed");
                                inner.apply_worker_outcome(id, &worker);
                            }
                        }
                        continue;
                    }
                    worker.refresh_rss_cache();
                    if worker.needs_recycle(inner.memory_limit_mb, inner.max_requests) {
                        info!(
                            worker = id,
                            requests = worker.requests_handled,
                            rss_mb = ?worker.cached_rss_mb,
                            "monitor: recycling idle worker"
                        );
                        match restart_worker(&mut worker, &inner.donor, &inner.spawn_gate).await {
                            Ok(()) => {
                                if inner.try_publish_ready(id) {
                                    inner.handoff_or_park(id);
                                } else {
                                    let _ = worker.shutdown().await;
                                    inner.apply_worker_outcome(id, &worker);
                                }
                            }
                            Err(err) => {
                                error!(worker = id, %err, "monitor recycle failed");
                                inner.apply_worker_outcome(id, &worker);
                            }
                        }
                    } else {
                        // Not recycling — return reserved Ready to the free list.
                        drop(worker);
                        let mut sched = inner.sched.lock().unwrap_or_else(|e| e.into_inner());
                        sched.restore_ready(id);
                    }
                }
            }
        });
    }

    pub async fn shutdown(&self) -> ShutdownReport {
        self.begin_drain();
        info!(pool = %self.inner.name, "shutting down worker pool");
        let mut report = ShutdownReport::default();
        // Cover Ready, Busy, Starting, Quarantined, and any owned process.
        for (id, slot) in self.inner.slots.iter().enumerate() {
            let mut worker = slot.lock().await;
            if !worker.owns_process() && matches!(self.inner.slot_state(id), SlotState::Empty) {
                continue;
            }
            match worker.shutdown().await {
                Ok(()) if !worker.owns_process() && !worker.is_quarantined() => {
                    self.inner
                        .sched
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .set_empty(id);
                    report.cleaned += 1;
                }
                Ok(()) | Err(_) => {
                    warn!(
                        worker = id,
                        quarantined = worker.is_quarantined(),
                        "worker shutdown incomplete"
                    );
                    self.inner
                        .sched
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .set_quarantined(id);
                    if worker.owns_process() || worker.is_quarantined() {
                        report.unreaped.push(id);
                    } else {
                        report.failed.push(id);
                    }
                }
            }
        }
        // Registry reconciliation (observe only — force phase kills separately).
        for id in 0..self.inner.slots.len() {
            if self.inner.processes.get_generation(id).is_some() {
                if !report.unreaped.contains(&id) {
                    report.unreaped.push(id);
                }
                self.inner
                    .sched
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .set_quarantined(id);
            }
        }
        if !report.is_clean() {
            warn!(
                pool = %self.inner.name,
                unreaped = ?report.unreaped,
                failed = ?report.failed,
                "pool shutdown incomplete"
            );
        }
        report
    }

    fn force_kill_remaining(&self) {
        for (id, slot) in self.inner.slots.iter().enumerate() {
            if let Ok(mut worker) = slot.try_lock() {
                worker.force_kill();
            } else {
                match self.inner.processes.supervisor_kill_slot(id) {
                    crate::process::KillOutcome::Sent { pid, .. }
                    | crate::process::KillOutcome::Gone { pid, .. } => warn!(
                        pool = %self.inner.name,
                        worker = id,
                        pid,
                        "force-killed busy worker via process registry"
                    ),
                    crate::process::KillOutcome::Kept { pid, reason, .. } => warn!(
                        pool = %self.inner.name,
                        worker = id,
                        pid,
                        %reason,
                        "force-kill via process registry incomplete"
                    ),
                    crate::process::KillOutcome::Stale { .. }
                    | crate::process::KillOutcome::Empty => {}
                }
            }
        }
    }

    /// Stop scaling then shut workers down, aborting if `deadline` elapses.
    pub async fn shutdown_with_deadline(&self, deadline: std::time::Instant) -> ShutdownReport {
        self.begin_drain();
        self.wait_inflight_starts(deadline).await;
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        let report = match timeout(left.max(Duration::from_millis(1)), self.shutdown()).await {
            Ok(report) => report,
            Err(_) => {
                warn!(
                    pool = %self.inner.name,
                    "pool shutdown timed out; forcing worker stop"
                );
                self.force_kill_remaining();
                ShutdownReport {
                    cleaned: 0,
                    unreaped: (0..self.inner.slots.len()).collect(),
                    failed: Vec::new(),
                }
            }
        };
        // Always force remaining unreaped / failed within remaining budget.
        if !report.is_clean() {
            warn!(
                pool = %self.inner.name,
                unreaped = report.unreaped.len(),
                failed = report.failed.len(),
                "pool shutdown had failures; forcing remaining workers"
            );
            self.force_kill_remaining();
        }
        report
    }

    fn pool_snapshot_json(metrics: &PoolMetrics, include_workers: bool) -> Value {
        let mut snap = json!({
            "min": metrics.workers_min,
            "max": metrics.workers_max,
            "started": metrics.started,
            "busy": metrics.busy,
            "idle": metrics.idle,
            "waiters": metrics.waiters,
            "scale_ups": metrics.scale_ups,
            "scale_downs": metrics.scale_downs,
            "rss_mb": metrics.rss_mb_total,
        });
        if include_workers {
            snap["workers"] = json!(metrics
                .workers
                .iter()
                .map(|w| json!({
                    "id": w.id,
                    "pid": w.pid,
                    "state": w.state,
                    "requests": w.requests,
                    "rss_mb": w.rss_mb,
                }))
                .collect::<Vec<_>>());
        }
        snap
    }
}

/// Short (+ optional long) worker pools. Split only when `REARM_LONG_PATHS` is set.
#[derive(Clone)]
pub struct PoolSet {
    short: WorkerPool,
    long: Option<WorkerPool>,
    long_paths: Arc<Vec<String>>,
    donor: Option<DonorHandle>,
}

impl PoolSet {
    pub async fn start(config: &Config) -> Result<Self> {
        let donor: Option<DonorHandle> = if config.fork_scale {
            if !crate::donor::fork_scale_supported() {
                warn!(
                    "REARM_FORK_SCALE=true but warm fork unsupported on this platform; cold spawn"
                );
                None
            } else {
                match DonorHandle::start(config).await {
                    Ok(d) => {
                        info!(effective_fork_scale = true, "warm fork donor ready");
                        Some(d)
                    }
                    Err(err) => {
                        warn!(
                            %err,
                            effective_fork_scale = false,
                            "donor start failed; cold spawn fallback"
                        );
                        None
                    }
                }
            }
        } else {
            info!(
                effective_fork_scale = false,
                "fork scale-up disabled (cold spawn only)"
            );
            None
        };

        let paths = config.long_paths_list();
        if paths.is_empty() {
            let short = WorkerPool::start(config, donor.clone()).await?;
            if let Some(ref d) = donor {
                Self::register_donor_applier(d, &short);
            }
            info!(
                fork_scale = donor.is_some(),
                "pool mode: single (REARM_LONG_PATHS empty)"
            );
            return Ok(Self {
                short,
                long: None,
                long_paths: Arc::new(Vec::new()),
                donor,
            });
        }

        let short = WorkerPool::start_named(
            config,
            "worker",
            config.workers_min(),
            config.workers_max_effective(),
            donor.clone(),
        )
        .await?;
        let long = WorkerPool::start_named(
            config,
            "long",
            config.long_workers_min(),
            config.long_workers_max_effective(),
            donor.clone(),
        )
        .await?;
        if let Some(ref d) = donor {
            Self::register_donor_applier(d, &short);
            Self::register_donor_applier(d, &long);
        }
        info!(
            long_paths = ?paths,
            long_min = config.long_workers_min(),
            long_max = config.long_workers_max_effective(),
            fork_scale = donor.is_some(),
            "pool mode: split short/long"
        );
        Ok(Self {
            short,
            long: Some(long),
            long_paths: Arc::new(paths),
            donor,
        })
    }

    fn register_donor_applier(donor: &DonorHandle, pool: &WorkerPool) {
        let weak = Arc::downgrade(&pool.inner);
        donor.register_outcome_applier(Arc::new(move |slot_key, gen, op, outcome| {
            let weak = weak.clone();
            Box::pin(async move {
                let Some(inner) = weak.upgrade() else {
                    return crate::donor::ApplyResult::OwnerMissing;
                };
                inner
                    .apply_abandoned_fork(&slot_key, gen, &op, outcome)
                    .await
            })
        }));
    }

    /// True when the *target* pool for `path` has a full waiter queue.
    pub fn is_path_admission_saturated(&self, path: &str) -> bool {
        if let Some(long) = &self.long {
            if path_matches_allowlist(path, &self.long_paths) {
                return long.is_admission_saturated();
            }
        }
        self.short.is_admission_saturated()
    }

    /// Route by path: allowlisted → long pool; everything else → short (or single).
    pub async fn forward(
        &self,
        path: &str,
        request: RequestFrame,
        uploads: crate::multipart::UploadCleanup,
        req_guard: crate::admission::RequestGuard,
    ) -> Result<(ResponseFrame, crate::admission::RequestGuard)> {
        if let Some(long) = &self.long {
            if path_matches_allowlist(path, &self.long_paths) {
                return long.forward(request, uploads, req_guard).await;
            }
        }
        self.short.forward(request, uploads, req_guard).await
    }

    pub fn begin_drain(&self) {
        self.short.begin_drain();
        if let Some(long) = &self.long {
            long.begin_drain();
        }
    }

    /// Build `/__rearm/metrics` body. Set `include_workers=false` (`?workers=0`) for compact JSONL.
    pub async fn metrics_json(&self, include_workers: bool) -> Value {
        let short_m = self.short.metrics().await;
        let long_m = if let Some(long) = &self.long {
            Some(long.metrics().await)
        } else {
            None
        };

        let mut started = short_m.started;
        let mut busy = short_m.busy;
        let mut idle = short_m.idle;
        let mut waiters = short_m.waiters;
        let mut scale_ups = short_m.scale_ups;
        let mut scale_downs = short_m.scale_downs;
        let mut rss_mb = short_m.rss_mb_total;
        let mut pids = short_m.pids.clone();

        let mut pools = json!({
            "short": WorkerPool::pool_snapshot_json(&short_m, include_workers),
        });

        let mode = if let Some(ref lm) = long_m {
            started += lm.started;
            busy += lm.busy;
            idle += lm.idle;
            waiters += lm.waiters;
            scale_ups += lm.scale_ups;
            scale_downs += lm.scale_downs;
            rss_mb = rss_mb.saturating_add(lm.rss_mb_total);
            pids.extend(lm.pids.iter().copied());
            pools["long"] = WorkerPool::pool_snapshot_json(lm, include_workers);
            "split"
        } else {
            "single"
        };

        let mut donor_json = json!(null);
        if let Some(donor) = &self.donor {
            let (pid, alive, donor_rss) = donor.metrics_status().await;
            if let Some(mb) = donor_rss {
                rss_mb = rss_mb.saturating_add(mb);
            }
            if let Some(p) = pid {
                pids.push(Pid::from_u32(p));
            }
            donor_json = json!({
                "pid": pid,
                "alive": alive,
                "rss_mb": donor_rss,
            });
        }

        let mut server_rss = 0u64;
        if let Ok(server_pid) = get_current_pid() {
            pids.push(server_pid);
            if let Some(mb) = rss_mb_from_proc_pid(server_pid.as_u32()) {
                server_rss = mb;
                rss_mb = rss_mb.saturating_add(mb);
            }
        }

        let (cpu_pct, host_cpus) = sample_cpu(&pids);
        let cpu_pct = (cpu_pct * 10.0).round() / 10.0;

        let effective_fork = self.donor.as_ref().is_some_and(|d| d.is_effective());
        let (fork_ops, fork_fallbacks) = self
            .donor
            .as_ref()
            .map(|d| (d.fork_ops(), d.fork_fallbacks()))
            .unwrap_or((0, 0));
        let ctrl = self.donor.as_ref().map(|d| d.fork_control_metrics());
        let startup_mode = if effective_fork {
            "warm_fork"
        } else {
            "cold_spawn"
        };

        let mut body = json!({
            "ok": true,
            "service": "rearm-server",
            "mode": mode,
            "fork_scale": self.donor.is_some(),
            "effective_fork_scale": effective_fork,
            "startup_mode": startup_mode,
            "ipc_timing": crate::ipc_timing::snapshot_json(),
            "fork_ops": fork_ops,
            "fork_fallbacks": fork_fallbacks,
            "forget_dropped": ctrl.as_ref().map(|c| c.forget_dropped).unwrap_or(0),
            "forget_handoff_rejected": ctrl.as_ref().map(|c| c.forget_handoff_rejected).unwrap_or(0),
            "recover_failures": ctrl.as_ref().map(|c| c.recover_failures).unwrap_or(0),
            "recover_attempts": ctrl.as_ref().map(|c| c.recover_attempts).unwrap_or(0),
            "forget_pending": ctrl.as_ref().map(|c| c.forget_queued + c.forget_inflight).unwrap_or(0),
            "forget_inflight": ctrl.as_ref().map(|c| c.forget_inflight).unwrap_or(0),
            "forget_high_water": ctrl.as_ref().map(|c| c.forget_high_water).unwrap_or(0),
            "fork_pending_ops": ctrl.as_ref().map(|c| c.pending_active + c.pending_abandoned + c.pending_resolving).unwrap_or(0),
            "fork_pending_active": ctrl.as_ref().map(|c| c.pending_active).unwrap_or(0),
            "fork_pending_abandoned": ctrl.as_ref().map(|c| c.pending_abandoned).unwrap_or(0),
            "fork_pending_resolving": ctrl.as_ref().map(|c| c.pending_resolving).unwrap_or(0),
            "oldest_fork_pending_ms": ctrl.as_ref().map(|c| c.oldest_pending_ms).unwrap_or(0),
            "donor_lifecycle": ctrl.as_ref().map(|c| c.phase.clone()).unwrap_or_else(|| "none".into()),
            "donor_epoch": ctrl.as_ref().and_then(|c| c.epoch),
            "epoch_cancelling": ctrl.as_ref().map(|c| c.epoch_cancelling).unwrap_or(false),
            "totals": {
                "started": started,
                "busy": busy,
                "idle": idle,
                "waiters": waiters,
                "rss_mb": rss_mb,
                "scale_ups": scale_ups,
                "scale_downs": scale_downs,
            },
            "donor": donor_json,
            "pools": pools,
            "host": {
                "cpus": host_cpus,
                "cpu_pct": cpu_pct,
                "server_rss_mb": server_rss,
            },
        });

        if mode == "split" {
            body["long_paths"] = json!(&*self.long_paths);
        }

        body
    }

    /// Human-readable multi-line summary for `?format=text`.
    pub fn metrics_text(value: &Value) -> String {
        let totals = &value["totals"];
        let pools = &value["pools"];
        let short = &pools["short"];
        let host = &value["host"];
        let donor = &value["donor"];

        let mut lines = Vec::new();
        lines.push(format!(
            "rearm-server mode={} fork_scale={} effective_fork_scale={} startup_mode={}",
            value["mode"].as_str().unwrap_or("?"),
            value["fork_scale"],
            value["effective_fork_scale"],
            value["startup_mode"].as_str().unwrap_or("?"),
        ));
        lines.push(format!(
            "totals started={} busy={} idle={} waiters={} rss_mb={} ups={} downs={}",
            totals["started"],
            totals["busy"],
            totals["idle"],
            totals["waiters"],
            totals["rss_mb"],
            totals["scale_ups"],
            totals["scale_downs"],
        ));
        lines.push(format!(
            "short {}/{} busy={} idle={} wait={} ups={} downs={} rss={}",
            short["started"],
            short["max"],
            short["busy"],
            short["idle"],
            short["waiters"],
            short["scale_ups"],
            short["scale_downs"],
            short["rss_mb"],
        ));
        if let Some(long) = pools.get("long") {
            lines.push(format!(
                "long {}/{} busy={} idle={} wait={} ups={} downs={} rss={}",
                long["started"],
                long["max"],
                long["busy"],
                long["idle"],
                long["waiters"],
                long["scale_ups"],
                long["scale_downs"],
                long["rss_mb"],
            ));
        }
        if !donor.is_null() {
            lines.push(format!(
                "donor pid={} alive={} rss_mb={}",
                donor["pid"], donor["alive"], donor["rss_mb"]
            ));
        }
        lines.push(format!(
            "host cpus={} cpu_pct={} server_rss_mb={}",
            host["cpus"], host["cpu_pct"], host["server_rss_mb"]
        ));
        lines.join("\n") + "\n"
    }

    pub async fn shutdown(&self) -> ShutdownReport {
        self.begin_drain();
        let mut report = self.short.shutdown().await;
        if let Some(long) = &self.long {
            report.merge(long.shutdown().await);
        }
        if let Some(donor) = &self.donor {
            if let Err(err) = donor.shutdown().await {
                warn!(%err, "donor shutdown incomplete");
                report.failed.push(usize::MAX); // sentinel: donor
                report.unreaped.push(usize::MAX);
            }
        }
        report
    }

    pub async fn shutdown_with_deadline(&self, deadline: std::time::Instant) -> ShutdownReport {
        self.begin_drain();
        let mut report = self.short.shutdown_with_deadline(deadline).await;
        if let Some(long) = &self.long {
            report.merge(long.shutdown_with_deadline(deadline).await);
        }
        if let Some(donor) = &self.donor {
            match donor.shutdown_with_deadline(deadline).await {
                Ok(()) => {}
                Err(err) => {
                    warn!(%err, "donor shutdown incomplete");
                    report.failed.push(usize::MAX);
                    report.unreaped.push(usize::MAX);
                }
            }
        }
        report
    }
}

/// Match request path against allowlist patterns (`/io-slow`, `/report*`, `/export/*`).
pub fn path_matches_allowlist(path: &str, patterns: &[String]) -> bool {
    let path = path.split('?').next().unwrap_or(path);
    patterns.iter().any(|pat| path_matches(path, pat))
}

fn path_matches(path: &str, pattern: &str) -> bool {
    if let Some(prefix) = pattern.strip_suffix('*') {
        return path.starts_with(prefix);
    }
    path == pattern || path.starts_with(&format!("{pattern}/"))
}

async fn restart_worker(
    worker: &mut Worker,
    donor: &Option<DonorHandle>,
    spawn_gate: &SpawnGate,
) -> Result<()> {
    worker.shutdown().await?;
    if worker.quarantine_holds_no_identity() {
        worker.clear_failed_attach();
    }
    if worker.is_quarantined() || worker.owns_process() {
        return Err(anyhow!(
            "worker {} quarantined after incomplete kill; refusing restart",
            worker.id
        ));
    }
    // Re-check after shutdown — gate is the only spawn authorization.
    if !spawn_gate.may_spawn() {
        return Err(anyhow!("pool draining; refusing worker start"));
    }
    worker.start_generation = worker.start_generation.wrapping_add(1);
    start_worker(worker, donor).await
}

/// Unified recovery: Busy → Recovering → Busy (same lease) or Quarantined/Empty.
/// Never publishes Ready while a lease is held (monitor cannot steal the slot).
async fn recover_slot(inner: &PoolInner, id: usize, lease_gen: u64) -> Result<()> {
    {
        let mut sched = inner.sched.lock().unwrap_or_else(|e| e.into_inner());
        if !sched.begin_recovery(id, lease_gen) {
            return Err(anyhow!(
                "worker {id} not recoverable from state {:?} gen={}",
                sched.state(id),
                sched.gen(id)
            ));
        }
    }
    let mut worker = inner.slots[id].lock().await;
    match restart_worker(&mut worker, &inner.donor, &inner.spawn_gate).await {
        Ok(()) => {
            if !inner.complete_recovery_under_lease(id, lease_gen) {
                let _ = worker.shutdown().await;
                inner.apply_worker_outcome(id, &worker);
                return Err(anyhow!(
                    "pool draining or lease lost; refused Busy restore for worker {id}"
                ));
            }
            Ok(())
        }
        Err(err) => {
            inner.apply_worker_outcome(id, &worker);
            Err(err)
        }
    }
}

/// Run one request. Returns `(response, needs_recycle)` so the caller can
/// deliver the HTTP body before performing a restart.
async fn run_on_worker(
    inner: &PoolInner,
    id: usize,
    lease_gen: u64,
    request: RequestFrame,
) -> Result<(ResponseFrame, bool)> {
    {
        let mut worker = inner.slots[id].lock().await;
        if worker.is_quarantined() {
            {
                let mut sched = inner.sched.lock().unwrap_or_else(|e| e.into_inner());
                sched.set_quarantined(id);
            }
            return Err(anyhow!("worker {id} is quarantined"));
        }
        if worker.has_exited() {
            drop(worker);
            recover_slot(inner, id, lease_gen).await?;
        }
    }

    let mut worker = inner.slots[id].lock().await;
    if !matches!(
        inner.slot_state(id),
        SlotState::Busy | SlotState::Recovering
    ) {
        return Err(anyhow!("worker {id} not Busy for dispatch"));
    }

    match timeout(Duration::from_secs(30), worker.handle(&request)).await {
        Ok(Ok(response)) => {
            // Request-count recycle only here; RSS uses the monitor cache.
            let recycle = worker.needs_recycle(0, inner.max_requests)
                || (inner.memory_limit_mb > 0
                    && worker
                        .cached_rss_mb
                        .is_some_and(|rss| rss >= inner.memory_limit_mb));
            Ok((response, recycle))
        }
        Ok(Err(err)) => {
            worker.stream = None;
            drop(worker);
            if let Err(rec_err) = recover_slot(inner, id, lease_gen).await {
                error!(worker = id, %rec_err, "IPC error recovery failed; slot quarantined");
            }
            Err(err)
        }
        Err(_) => {
            warn!(worker = id, "PHP worker handle timed out; restarting");
            worker.stream = None;
            drop(worker);
            if let Err(rec_err) = recover_slot(inner, id, lease_gen).await {
                error!(worker = id, %rec_err, "timeout recovery failed; slot quarantined");
            }
            Err(anyhow!("PHP worker timed out after 30s"))
        }
    }
}

fn rss_mb_from_proc_pid(pid: u32) -> Option<u64> {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            let kb: u64 = rest.split_whitespace().next()?.parse().ok()?;
            return Some(kb / 1024);
        }
    }
    None
}

fn sample_cpu(pids: &[Pid]) -> (f32, usize) {
    let mut sys = System::new();
    let host_cpus = sys.cpus().len().max(1);
    if pids.is_empty() {
        return (0.0, host_cpus);
    }
    sys.refresh_processes(ProcessesToUpdate::Some(pids), true);
    std::thread::sleep(Duration::from_millis(50));
    sys.refresh_processes(ProcessesToUpdate::Some(pids), true);
    let mut cpu = 0.0f32;
    for pid in pids {
        if let Some(proc) = sys.process(*pid) {
            cpu += proc.cpu_usage();
        }
    }
    (cpu, host_cpus)
}

#[cfg(test)]
mod allowlist_tests {
    use super::*;

    #[test]
    fn exact_and_prefix_and_glob() {
        let patterns = vec!["/io-slow".into(), "/report*".into(), "/export".into()];
        assert!(path_matches_allowlist("/io-slow", &patterns));
        assert!(path_matches_allowlist("/io-slow/extra", &patterns));
        assert!(path_matches_allowlist("/report", &patterns));
        assert!(path_matches_allowlist("/report-csv", &patterns));
        assert!(path_matches_allowlist("/export/x", &patterns));
        assert!(!path_matches_allowlist("/fast", &patterns));
        assert!(!path_matches_allowlist("/io", &patterns));
    }

    #[test]
    fn strips_query_string() {
        let patterns = vec!["/slow".into()];
        assert!(path_matches_allowlist("/slow?x=1", &patterns));
    }
}

#[cfg(test)]
mod sched_tests {
    use super::*;

    #[test]
    fn ready_queue_membership_is_one_to_one() {
        let mut s = SchedCore::new(3);
        let ids = s.reserve_empty(2);
        assert_eq!(ids, vec![0, 1]);
        s.publish_ready(0);
        s.publish_ready(1);
        assert_eq!(s.ready_count(), 2);
        assert_eq!(s.free.len(), 2);

        let (id, gen) = s.try_lease().expect("lease");
        assert_eq!(id, 0);
        assert_eq!(s.state(0), SlotState::Busy);
        assert_eq!(s.free.len(), 1);
        assert!(!s.free.iter().any(|&x| x == 0));

        assert!(s.release_lease(0, gen));
        s.park_ready(0);
        assert_eq!(s.state(0), SlotState::Ready);
        assert_eq!(s.free.iter().filter(|&&x| x == 0).count(), 1);
    }

    #[test]
    fn stale_lease_release_does_not_mutate() {
        let mut s = SchedCore::new(1);
        s.reserve_empty(1);
        let gen = s.publish_ready(0);
        let (id, lease_gen) = s.try_lease().unwrap();
        assert_eq!(id, 0);
        assert_eq!(lease_gen, gen);

        // Monitor republishes a new generation while old lease is outstanding.
        s.mark_starting(0);
        let new_gen = s.publish_ready(0);
        assert_ne!(new_gen, lease_gen);
        assert!(!s.release_lease(0, lease_gen));
        assert_eq!(s.state(0), SlotState::Ready);
        assert_eq!(s.free.iter().filter(|&&x| x == 0).count(), 1);
    }

    #[test]
    fn recovery_failure_quarantines_not_ready() {
        let mut s = SchedCore::new(1);
        s.reserve_empty(1);
        let gen = s.publish_ready(0);
        let _ = s.try_lease().unwrap();
        assert!(s.begin_recovery(0, gen));
        assert_eq!(s.state(0), SlotState::Recovering);
        s.set_quarantined(0);
        assert!(!s.release_lease(0, gen));
        assert_eq!(s.state(0), SlotState::Quarantined);
        assert!(s.free.is_empty());
    }

    #[test]
    fn reserve_ready_removes_from_free_before_work() {
        let mut s = SchedCore::new(2);
        s.reserve_empty(1);
        s.publish_ready(0);
        assert!(s.reserve_ready(0));
        assert_eq!(s.state(0), SlotState::Starting);
        assert!(s.free.is_empty());
        assert!(s.try_lease().is_none());
        // Failed work → quarantine, then empty, then scale can reuse.
        s.set_quarantined(0);
        s.set_empty(0);
        let again = s.reserve_empty(1);
        assert_eq!(again, vec![0]);
    }

    #[test]
    fn under_lease_recovery_stays_busy() {
        let mut s = SchedCore::new(1);
        s.reserve_empty(1);
        let gen = s.publish_ready(0);
        let (_, lease_gen) = s.try_lease().unwrap();
        assert_eq!(gen, lease_gen);
        assert!(s.begin_recovery(0, lease_gen));
        assert_eq!(s.state(0), SlotState::Recovering);
        assert_eq!(s.ready_count(), 0);
        assert!(!s.reserve_ready(0)); // monitor cannot steal
        assert!(s.complete_recovery(0, lease_gen));
        assert_eq!(s.state(0), SlotState::Busy);
        assert_eq!(s.gen(0), lease_gen);
        assert!(s.release_lease(0, lease_gen));
        s.park_ready(0);
        assert_eq!(s.free, VecDeque::from([0]));
    }

    #[test]
    fn begin_recovery_rejects_ready_without_lease() {
        let mut s = SchedCore::new(1);
        s.reserve_empty(1);
        let gen = s.publish_ready(0);
        assert!(!s.begin_recovery(0, gen));
        assert_eq!(s.state(0), SlotState::Ready);
    }

    #[test]
    fn reserve_empty_zero_want() {
        let mut s = SchedCore::new(2);
        assert!(s.reserve_empty(0).is_empty());
        assert_eq!(s.state(0), SlotState::Empty);
    }

    #[test]
    fn shutdown_report_clean_when_empty() {
        let r = ShutdownReport::default();
        assert!(r.is_clean());
        let dirty = ShutdownReport {
            cleaned: 1,
            unreaped: vec![2],
            failed: Vec::new(),
        };
        assert!(!dirty.is_clean());
    }
}
