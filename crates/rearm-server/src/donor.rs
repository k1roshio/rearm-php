//! Shared warm PHP donor: boots Laravel once, then `pcntl_fork`s children for scale-up.
//!
//! Ownership model (transactional warm fork):
//! 1. PREPARE — register durable `PendingFork(operation_id)` before sending FORK.
//! 2. FORK — donor creates the child; PHP holds identity pin (no waitpid) until pin.
//! 3. REGISTER — open pidfd on the numeric PID while PHP still pins the zombie.
//! 4. PIN — `fork-pin` releases PHP identity pin (safe after pidfd exists).
//! 5. CONNECT — Rust connects to the unique worker socket.
//! 6. ACK / STATUS — only then Committed (schedulable Ready) and fork_ops++.
//! 7. ABORT — cold fallback only after AbortedReaped or proven NeverCreated / NeverSent.

use crate::config::Config;
use crate::process::{ProcessRegistry, SpawnGate};
use crate::worker::Worker;
use anyhow::{anyhow, Context, Result};
use futures::future::BoxFuture;
use rearm_protocol::RequestFrame;
use serde::Deserialize;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, Notify};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tracing::{info, warn};
use uuid::Uuid;

/// Public fork-control plane metrics for `/__rearm/metrics`.
#[derive(Debug, Clone)]
pub struct ForkControlMetrics {
    pub phase: String,
    pub epoch: Option<u64>,
    pub pending_active: usize,
    pub pending_abandoned: usize,
    pub pending_resolving: usize,
    pub oldest_pending_ms: u64,
    pub forget_queued: usize,
    pub forget_inflight: usize,
    pub forget_high_water: usize,
    /// Actual FORGET obligation loss (exhausted / proven drop / capacity without ownership).
    pub forget_dropped: u64,
    /// Handoff conflict/capacity with pending retained (not an actual loss).
    pub forget_handoff_rejected: u64,
    pub recover_failures: u32,
    pub recover_attempts: u64,
    pub epoch_cancelling: bool,
}

/// Result of delivering a terminal abandoned-fork proof to a pool/slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApplyResult {
    /// Local ownership cleared; pending may be forgotten.
    Applied,
    /// Same op already fully applied (idempotent retry).
    AlreadyApplied,
    /// This pool is not the owner of `slot_key` (try next applier).
    NotMyPool,
    /// Matching slot gone / Weak dropped — not proof of cleanup.
    OwnerMissing,
    /// Generation or op token mismatch on the owning slot.
    StaleGeneration,
    /// Token matched but local cleanup incomplete; retry apply later.
    Retry,
}

impl ApplyResult {
    pub fn capacity_restored(self) -> bool {
        matches!(self, Self::Applied | Self::AlreadyApplied)
    }

    /// Only these allow retiring the donor pending ledger.
    fn allows_pending_retire(self) -> bool {
        matches!(self, Self::Applied | Self::AlreadyApplied)
    }
}

/// Apply a terminal abandoned-fork proof to the owning pool/slot.
pub type ForkOutcomeApplier =
    Arc<dyn Fn(String, u64, String, ForkOutcome) -> BoxFuture<'static, ApplyResult> + Send + Sync>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OpPhase {
    /// Live `fork_into` owns the op — reconciler must not Abort.
    Active,
    /// Caller finished with unresolved ownership; supervisor may Abort.
    Abandoned,
    /// Reconciler claimed exclusive Abort/apply.
    Resolving,
}

/// RAII: on cancel/panic, hand Active → Abandoned without Abort-in-Drop.
struct ForkOpGuard {
    pending: Arc<StdMutex<HashMap<String, PendingFork>>>,
    wake: Arc<Notify>,
    operation_id: String,
    armed: bool,
}

impl ForkOpGuard {
    fn arm(
        pending: Arc<StdMutex<HashMap<String, PendingFork>>>,
        wake: Arc<Notify>,
        operation_id: String,
    ) -> Self {
        Self {
            pending,
            wake,
            operation_id,
            armed: true,
        }
    }

    /// Caller finished ownership transfer (terminal remove or explicit abandon).
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for ForkOpGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(p) = pending.get_mut(&self.operation_id) {
            if p.phase == OpPhase::Active {
                p.phase = OpPhase::Abandoned;
                warn!(
                    operation_id = %self.operation_id,
                    slot = %p.slot_key,
                    gen = p.slot_generation,
                    "fork op abandoned via ForkOpGuard Drop"
                );
                drop(pending);
                self.wake.notify_one();
            }
        }
    }
}

/// RAII: Resolving → Abandoned if supervisor claim is cancelled before terminal retire.
struct ResolvingClaimGuard {
    pending: Arc<StdMutex<HashMap<String, PendingFork>>>,
    wake: Arc<Notify>,
    operation_id: String,
    armed: bool,
}

impl ResolvingClaimGuard {
    fn arm(
        pending: Arc<StdMutex<HashMap<String, PendingFork>>>,
        wake: Arc<Notify>,
        operation_id: String,
    ) -> Self {
        Self {
            pending,
            wake,
            operation_id,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for ResolvingClaimGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(p) = pending.get_mut(&self.operation_id) {
            if p.phase == OpPhase::Resolving {
                p.phase = OpPhase::Abandoned;
                drop(pending);
                self.wake.notify_one();
            }
        }
    }
}

/// Result of scanning the FORGET queue for a due claim.
struct ClaimDue {
    claim: Option<ForgetEntry>,
    /// Stale-vs-live-session drops observed during this scan (always reported).
    dropped: usize,
}

/// Soft success from [`ForgetBook::try_enqueue`] — distinct from hard `Err`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EnqueueOutcome {
    Queued,
    Deferred,
    AlreadyPresent,
    ProvenRetired,
}

/// Single-mutex FORGET ledger: queue + inflight + reserved + deferred + local-gen watermark.
#[derive(Default)]
struct ForgetBook {
    queue: VecDeque<ForgetEntry>,
    inflight: HashMap<String, ForgetEntry>,
    /// Active fork ops that reserved a future FORGET slot (op → wire epoch).
    reserved: HashMap<String, u64>,
    /// Entries awaiting repair after epoch mismatch (still count toward CAP).
    deferred: HashMap<String, ForgetEntry>,
    high_water: usize,
    /// Unique ops across mutually exclusive states (O(1) CAP / depth).
    occupied: usize,
    /// Wire epoch currently admitted (protocol nonce).
    active_epoch: Option<u64>,
    /// Monotonic local generation of activations (never reused).
    local_gen: u64,
    /// Wire epoch → local gen at activation.
    epoch_to_gen: HashMap<u64, u64>,
    /// Local gens strictly below this watermark are permanently retired.
    retired_before_gen: u64,
}

impl ForgetBook {
    const CAP: usize = 256;

    /// Unique ForkKey ops across Reserved|Deferred|Queued|Inflight (O(1)).
    fn depth(&self) -> usize {
        self.occupied
    }

    fn note_hwm(&mut self) {
        if self.occupied > self.high_water {
            self.high_water = self.occupied;
        }
    }

    fn contains(&self, op: &str) -> bool {
        self.reserved.contains_key(op)
            || self.deferred.contains_key(op)
            || self.inflight.contains_key(op)
            || self.queue.iter().any(|e| e.operation_id == op)
    }

    /// Decrement only after an actual remove that left `op` absent (existed→absent).
    /// Never call for no-op / missing-op replays — that drifts CAP downward.
    fn dec_occupied_after_remove(&mut self, op: &str, removed: bool) {
        if !removed {
            return;
        }
        if self.contains(op) {
            return;
        }
        debug_assert!(
            self.occupied > 0,
            "occupied underflow for op={op} (cached drift)"
        );
        self.occupied = self
            .occupied
            .checked_sub(1)
            .expect("occupied underflow: CAP counter drift");
    }

    fn inc_occupied_new(&mut self) {
        self.occupied = self.occupied.saturating_add(1);
        self.note_hwm();
    }

    /// Independent oracle: union of all operation_ids (not the cached counter).
    fn oracle_depth(&self) -> usize {
        let mut keys = HashSet::new();
        keys.extend(self.reserved.keys().cloned());
        keys.extend(self.deferred.keys().cloned());
        keys.extend(self.inflight.keys().cloned());
        for e in &self.queue {
            keys.insert(e.operation_id.clone());
        }
        keys.len()
    }

    /// Recompute occupied after bulk drains (promote/retire). Not on hot path.
    fn recompute_occupied(&mut self) {
        self.occupied = self.oracle_depth();
        self.note_hwm();
    }

    fn gen_of(&self, epoch: u64) -> Option<u64> {
        self.epoch_to_gen.get(&epoch).copied()
    }

    fn epoch_proven_retired(&self, epoch: u64) -> bool {
        self.gen_of(epoch)
            .is_some_and(|g| g < self.retired_before_gen)
    }

    fn epoch_live(&self, epoch: u64) -> bool {
        self.active_epoch == Some(epoch)
            && self
                .gen_of(epoch)
                .is_some_and(|g| g >= self.retired_before_gen)
    }

    /// Activate wire epoch under a new local generation. Never revives a retired gen.
    /// Refuses replacing a different live epoch without prior retire.
    fn set_active_epoch(&mut self, epoch: u64) -> Result<u64, &'static str> {
        if let Some(g) = self.gen_of(epoch) {
            if g < self.retired_before_gen {
                return Err("epoch_previously_retired");
            }
            if self.active_epoch == Some(epoch) {
                return Ok(g);
            }
        }
        if let Some(cur) = self.active_epoch {
            if cur != epoch {
                return Err("previous_epoch_not_retired");
            }
        }
        self.local_gen = self.local_gen.saturating_add(1);
        let gen = self.local_gen;
        self.epoch_to_gen.insert(epoch, gen);
        self.active_epoch = Some(epoch);
        Ok(gen)
    }

    /// Undo a book activation that never published to donor_epoch (split-state rollback).
    fn rollback_uncommitted_epoch(&mut self, epoch: u64) {
        if self.active_epoch == Some(epoch) {
            self.active_epoch = None;
            // Do not advance retired watermark — epoch was never committed.
            self.epoch_to_gen.remove(&epoch);
        }
    }

    /// Reserve capacity before FORK send. Err when ledger full.
    /// Epoch-checks all four indexes; foreign epoch → mismatch/conflict (no mutate).
    fn try_reserve(&mut self, operation_id: &str, epoch: u64) -> Result<(), &'static str> {
        if !self.epoch_live(epoch) {
            return Err("epoch_retired");
        }
        let (reserved, deferred, inflight, queued) = self.op_epochs(operation_id);
        let foreign = [reserved, deferred, inflight, queued]
            .into_iter()
            .flatten()
            .any(|ep| ep != epoch);
        if foreign {
            return if reserved.is_some_and(|r| r != epoch) {
                Err("reservation_epoch_mismatch")
            } else {
                Err("fork_key_conflict")
            };
        }
        if reserved == Some(epoch)
            || deferred == Some(epoch)
            || inflight == Some(epoch)
            || queued == Some(epoch)
        {
            // Already obligated for this ForkKey — idempotent.
            return Ok(());
        }
        if self.occupied >= Self::CAP {
            return Err("capacity");
        }
        self.reserved.insert(operation_id.to_string(), epoch);
        self.inc_occupied_new();
        Ok(())
    }

    /// Release reservation only when (op, epoch) matches — stale completion is a no-op.
    fn release_reservation(&mut self, operation_id: &str, epoch: u64) -> bool {
        match self.reserved.get(operation_id).copied() {
            Some(ep) if ep == epoch => {
                let removed = self.reserved.remove(operation_id).is_some();
                self.dec_occupied_after_remove(operation_id, removed);
                true
            }
            _ => false,
        }
    }

    /// Observe all four indexes for `op` (epochs only; no mutation).
    fn op_epochs(&self, op: &str) -> (Option<u64>, Option<u64>, Option<u64>, Option<u64>) {
        let reserved = self.reserved.get(op).copied();
        let deferred = self.deferred.get(op).map(|e| e.epoch);
        let inflight = self.inflight.get(op).map(|e| e.epoch);
        let queued = self
            .queue
            .iter()
            .find(|e| e.operation_id == op)
            .map(|e| e.epoch);
        (reserved, deferred, inflight, queued)
    }

    /// Convert Reserved → Deferred (same capacity unit). Validates all four indexes
    /// before any mutation; on Err the ledger is unchanged. Same-epoch deferred is
    /// retained as-is (no silent attempts/next_at overwrite).
    fn defer_entry(&mut self, entry: ForgetEntry) -> Result<(), (ForgetEntry, &'static str)> {
        let op = entry.operation_id.as_str();
        let (reserved, deferred, inflight, queued) = self.op_epochs(op);
        let want = entry.epoch;
        let foreign = [reserved, deferred, inflight, queued]
            .into_iter()
            .flatten()
            .any(|ep| ep != want);
        if foreign {
            let reason = if reserved.is_some_and(|r| r != want) {
                "reservation_epoch_mismatch"
            } else {
                "fork_key_conflict"
            };
            return Err((entry, reason));
        }
        let has_reserved = reserved.is_some();
        let has_deferred = deferred.is_some();
        let has_inflight = inflight.is_some();
        let has_queued = queued.is_some();
        if has_inflight || has_queued {
            // Normalize: strip matching reserved/deferred tokens; authority is
            // already inflight/queued (occupied unchanged while those remain).
            if has_reserved {
                self.reserved.remove(op);
            }
            if has_deferred {
                self.deferred.remove(op);
            }
            return Ok(());
        }
        if has_deferred {
            if has_reserved {
                self.reserved.remove(op);
                // occupied unchanged (still deferred).
            }
            return Ok(());
        }
        if !has_reserved && self.occupied >= Self::CAP {
            return Err((entry, "capacity"));
        }
        if has_reserved {
            self.reserved.remove(op);
            self.deferred.insert(entry.operation_id.clone(), entry);
            // occupied unchanged (reserved → deferred).
        } else {
            self.deferred.insert(entry.operation_id.clone(), entry);
            self.inc_occupied_new();
        }
        Ok(())
    }

    /// Promote deferred → queued when entry epoch is live (exactly-once state replace).
    fn promote_deferred(&mut self) {
        let live = self.active_epoch;
        let retired_before = self.retired_before_gen;
        let mut keep = HashMap::new();
        let pending: Vec<(String, ForgetEntry)> = self.deferred.drain().collect();
        for (op, e) in pending {
            let gen = self.epoch_to_gen.get(&e.epoch).copied();
            let proven_retired = gen.is_some_and(|g| g < retired_before);
            if proven_retired {
                continue;
            }
            if live == Some(e.epoch) {
                if !self.inflight.contains_key(&op)
                    && !self.queue.iter().any(|q| q.operation_id == op)
                {
                    self.queue.push_back(e);
                }
            } else {
                keep.insert(op, e);
            }
        }
        self.deferred = keep;
        self.recompute_occupied();
    }

    /// Enqueue converting a prior reservation/deferred, or consuming a free slot.
    /// Soft outcomes ([`EnqueueOutcome::Deferred`], [`EnqueueOutcome::ProvenRetired`])
    /// intentionally mutate; hard `Err` leaves the ledger unchanged.
    fn try_enqueue(
        &mut self,
        entry: ForgetEntry,
    ) -> Result<EnqueueOutcome, (ForgetEntry, &'static str)> {
        let op = entry.operation_id.clone();
        let (reserved, deferred, inflight, queued) = self.op_epochs(&op);

        if self.epoch_proven_retired(entry.epoch) {
            let mut removed = false;
            if reserved == Some(entry.epoch) {
                removed |= self.reserved.remove(&op).is_some();
            }
            if deferred == Some(entry.epoch) {
                removed |= self.deferred.remove(&op).is_some();
            }
            // Only existed→absent: missing-op / already-cleared replay must not drift CAP.
            self.dec_occupied_after_remove(&op, removed);
            debug_assert_eq!(self.occupied, self.oracle_depth());
            return Ok(EnqueueOutcome::ProvenRetired);
        }

        let want = entry.epoch;
        let foreign = [reserved, deferred, inflight, queued]
            .into_iter()
            .flatten()
            .any(|ep| ep != want);
        if foreign {
            let reason = if reserved.is_some_and(|r| r != want) {
                "reservation_epoch_mismatch"
            } else {
                "fork_key_conflict"
            };
            return Err((entry, reason));
        }

        if self.active_epoch != Some(entry.epoch) {
            self.defer_entry(entry)?;
            return Ok(EnqueueOutcome::Deferred);
        }

        let had_reserved = reserved == Some(entry.epoch);
        let had_deferred = deferred == Some(entry.epoch);
        let had_inflight = inflight == Some(entry.epoch);
        let had_queued = queued == Some(entry.epoch);

        if (had_inflight || had_queued) && (had_reserved || had_deferred) {
            if had_reserved {
                self.reserved.remove(&op);
            }
            if had_deferred {
                self.deferred.remove(&op);
            }
            // occupied unchanged (still inflight/queued).
            return Ok(EnqueueOutcome::AlreadyPresent);
        }
        if had_inflight || had_queued {
            return Ok(EnqueueOutcome::AlreadyPresent);
        }
        if had_reserved && had_deferred {
            return Err((entry, "fork_key_conflict"));
        }
        if !had_reserved && !had_deferred && self.occupied >= Self::CAP {
            return Err((entry, "capacity"));
        }

        if had_reserved {
            self.reserved.remove(&op);
        }
        if had_deferred {
            self.deferred.remove(&op);
        }
        let new_unit = !had_reserved && !had_deferred;
        self.queue.push_back(entry);
        if new_unit {
            self.inc_occupied_new();
        }
        Ok(EnqueueOutcome::Queued)
    }

    /// Claim one due entry using **book.active_epoch** only.
    /// `dropped` counts only proven-retired rows.
    fn claim_due(&mut self, now: Instant) -> ClaimDue {
        self.promote_deferred();
        let Some(live) = self.active_epoch else {
            return ClaimDue {
                claim: None,
                dropped: 0,
            };
        };
        let mut rest = VecDeque::new();
        let mut claimed = None;
        let mut dropped = 0usize;
        while let Some(e) = self.queue.pop_front() {
            if self.epoch_proven_retired(e.epoch) {
                dropped += 1;
                // Already popped from queue — that counts as a remove.
                self.dec_occupied_after_remove(&e.operation_id, true);
                continue;
            }
            if e.epoch != live {
                rest.push_back(e);
                continue;
            }
            if claimed.is_none() && e.next_at <= now && !self.inflight.contains_key(&e.operation_id)
            {
                // queue → inflight: same occupied unit.
                self.inflight.insert(e.operation_id.clone(), e.clone());
                claimed = Some(e);
            } else {
                rest.push_back(e);
            }
        }
        self.queue = rest;
        ClaimDue {
            claim: claimed,
            dropped,
        }
    }

    /// Retire wire epoch via local-gen watermark (never revivable).
    /// Returns unique ops **actually removed** from queue/reserved/deferred.
    /// Inflight is left for [`ForgetClaimGuard`] to account exactly once on
    /// complete/cancel — never counted here (avoids double `forget_dropped`).
    fn retire_epoch(&mut self, retired: u64) -> usize {
        let mut ops = HashSet::new();
        for e in &self.queue {
            if e.epoch == retired {
                ops.insert(e.operation_id.clone());
            }
        }
        for (op, ep) in &self.reserved {
            if *ep == retired {
                ops.insert(op.clone());
            }
        }
        for (op, e) in &self.deferred {
            if e.epoch == retired {
                ops.insert(op.clone());
            }
        }
        let removed = ops.len();
        self.queue.retain(|e| e.epoch != retired);
        self.reserved.retain(|_, ep| *ep != retired);
        self.deferred.retain(|_, e| e.epoch != retired);
        // Inflight stays until guard observes watermark; recompute excludes only removed.
        self.recompute_occupied();
        if let Some(g) = self.gen_of(retired) {
            self.retired_before_gen = self.retired_before_gen.max(g.saturating_add(1));
        }
        if self.active_epoch == Some(retired) {
            self.active_epoch = None;
        }
        removed
    }

    /// Clear inflight row and adjust occupied when the op leaves the ledger entirely.
    fn take_inflight(&mut self, op: &str) -> Option<ForgetEntry> {
        let e = self.inflight.remove(op)?;
        self.dec_occupied_after_remove(op, true);
        Some(e)
    }
}

/// RAII: FORGET in-flight claim — cancel/abort requeues same epoch; complete retires.
/// Epoch liveness is decided under `book` mutex (same linearization as retire_epoch).
struct ForgetClaimGuard {
    book: Arc<StdMutex<ForgetBook>>,
    forget_dropped: Arc<AtomicU64>,
    entry: Option<ForgetEntry>,
    /// When true, Drop only clears inflight (no requeue).
    completed: bool,
}

impl ForgetClaimGuard {
    fn take(
        book: Arc<StdMutex<ForgetBook>>,
        forget_dropped: Arc<AtomicU64>,
        entry: ForgetEntry,
    ) -> Self {
        Self {
            book,
            forget_dropped,
            entry: Some(entry),
            completed: false,
        }
    }

    fn operation_id(&self) -> &str {
        self.entry
            .as_ref()
            .map(|e| e.operation_id.as_str())
            .unwrap_or("")
    }

    fn next_attempts(&self) -> u32 {
        self.entry
            .as_ref()
            .map(|e| e.attempts.saturating_add(1))
            .unwrap_or(1)
    }

    fn complete(mut self) {
        self.completed = true;
        if let Some(e) = self.entry.take() {
            let mut book = self.book.lock().unwrap_or_else(|err| err.into_inner());
            let _ = book.take_inflight(&e.operation_id);
        }
    }

    fn defer_retry(mut self, attempts: u32, next_at: Instant) {
        if let Some(mut e) = self.entry.take() {
            let entry_epoch = e.epoch;
            e.attempts = attempts;
            e.next_at = next_at;
            let mut book = self.book.lock().unwrap_or_else(|err| err.into_inner());
            let _ = book.take_inflight(&e.operation_id);
            if !book.epoch_live(entry_epoch) {
                self.forget_dropped.fetch_add(1, Ordering::Relaxed);
                warn!(
                    op = %e.operation_id,
                    entry_epoch,
                    "forget retry dropped: epoch retired"
                );
                self.completed = true;
                return;
            }
            if let Err((e, reason)) = book.try_enqueue(e) {
                self.forget_dropped.fetch_add(1, Ordering::Relaxed);
                warn!(op = %e.operation_id, %reason, "forget retry dropped");
            }
        }
        self.completed = true;
    }
}

impl Drop for ForgetClaimGuard {
    fn drop(&mut self) {
        let Some(e) = self.entry.take() else {
            return;
        };
        let entry_epoch = e.epoch;
        let mut book = self.book.lock().unwrap_or_else(|err| err.into_inner());
        let _ = book.take_inflight(&e.operation_id);
        if self.completed {
            return;
        }
        if !book.epoch_live(entry_epoch) {
            self.forget_dropped.fetch_add(1, Ordering::Relaxed);
            warn!(
                op = %e.operation_id,
                entry_epoch,
                "forget cancel-restore dropped: epoch retired"
            );
            return;
        }
        if let Err((e, reason)) = book.try_enqueue(e) {
            self.forget_dropped.fetch_add(1, Ordering::Relaxed);
            warn!(
                op = %e.operation_id,
                %reason,
                "forget cancel-restore dropped: capacity"
            );
        }
    }
}

/// If recover is cancelled mid-await, leave Degraded instead of stuck Recovering.
/// When lifecycle mutex is contended, set `heal` so the next owner of the lock heals.
struct RecoveringGuard {
    lifecycle: Arc<Mutex<Lifecycle>>,
    heal: Arc<AtomicBool>,
    heal_gen: Arc<AtomicU64>,
    epoch_cancelling: Arc<AtomicBool>,
    gen: u64,
    finished: bool,
}

impl RecoveringGuard {
    fn new(
        lifecycle: Arc<Mutex<Lifecycle>>,
        heal: Arc<AtomicBool>,
        heal_gen: Arc<AtomicU64>,
        epoch_cancelling: Arc<AtomicBool>,
        gen: u64,
    ) -> Self {
        Self {
            lifecycle,
            heal,
            heal_gen,
            epoch_cancelling,
            gen,
            finished: false,
        }
    }

    fn disarm(mut self) {
        self.finished = true;
    }

    /// Single sync transition: Recovering→Degraded for `gen`.
    /// Does NOT clear epoch_cancelling — admission stays fenced until owners quiesce.
    fn heal_locked(life: &mut Lifecycle, gen: u64) -> bool {
        if life.phase == LifecyclePhase::Recovering && life.generation == gen {
            life.phase = LifecyclePhase::Degraded;
            warn!(
                gen,
                "recover cancelled mid-flight; lifecycle → Degraded (cancel fence retained)"
            );
            true
        } else {
            false
        }
    }
}

impl Drop for RecoveringGuard {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        // Always mark heal so a contended lock cannot leave Recovering forever.
        self.heal_gen.store(self.gen, Ordering::SeqCst);
        self.heal.store(true, Ordering::SeqCst);
        if let Ok(mut life) = self.lifecycle.try_lock() {
            if Self::heal_locked(&mut life, self.gen) {
                self.heal.store(false, Ordering::SeqCst);
            }
        }
        let _ = &self.epoch_cancelling; // retained until owners quiesce / finish_recover
    }
}

/// Terminal / intermediate outcomes for one fork operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForkOutcome {
    /// Remote PHP proof: child confirmed reaped for this op/epoch (wire `aborted_reaped`).
    AbortedReaped,
    /// Confirmed absence of creation for this op/epoch.
    NeverCreated,
    /// Donor still has a live pending child.
    Pending,
    /// Ownership transferred; worker may be published Ready.
    Committed,
    /// Cannot prove safety — quarantine, no cold spawn.
    Unknown,
    /// Donor process dead; child fate unproven (no PID / no identity).
    DonorDeadUnresolved,
    /// Donor dead with known child_pid — local pidfd/Child must prove death (never synthetic remote reap).
    LocalReapRequired,
}

impl ForkOutcome {
    /// Safe to restore capacity / cold fallback after apply succeeds.
    /// LocalReapRequired is NOT safe — PID is an address, not a death proof.
    pub fn allows_cold_fallback(&self) -> bool {
        matches!(self, Self::AbortedReaped | Self::NeverCreated)
    }

    /// Authentic remote proof — empty local slot may clear without local kill.
    pub fn is_remote_reap_proof(&self) -> bool {
        matches!(self, Self::AbortedReaped | Self::NeverCreated)
    }

    /// Requires local process identity kill; do not invent Empty without pidfd/Child.
    pub fn requires_local_reap(&self) -> bool {
        matches!(self, Self::LocalReapRequired)
    }

    fn from_php(s: &str) -> Self {
        match s {
            "aborted_reaped" => Self::AbortedReaped,
            "never_created" => Self::NeverCreated,
            "pending" => Self::Pending,
            "committed" => Self::Committed,
            "donor_dead_unresolved" => Self::DonorDeadUnresolved,
            "local_reap_required" => Self::LocalReapRequired,
            _ => Self::Unknown,
        }
    }
}

/// Immutable transaction identity for PIN/ACK/ABORT/STATUS/FORGET.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForkKey {
    pub epoch: u64,
    pub operation_id: String,
}

impl ForkKey {
    pub fn new(epoch: u64, operation_id: impl Into<String>) -> Self {
        Self {
            epoch,
            operation_id: operation_id.into(),
        }
    }
}

/// Durable in-flight fork op — survives Drop/cancel until reconciled.
#[derive(Debug, Clone)]
struct PendingFork {
    #[allow(dead_code)]
    operation_id: String,
    /// `pool_key:slot_id` — unique across short/long pools sharing one donor.
    slot_key: String,
    /// Scheduler start incarnation; stale ACK/Abort must not touch a new generation.
    slot_generation: u64,
    #[allow(dead_code)]
    sock: String,
    /// True once we enter the donor RPC await (PossiblySent — not wire proof).
    fork_sent: bool,
    /// Child PID from FORK response (for pin/ACK identity checks).
    #[allow(dead_code)]
    child_pid: Option<u32>,
    /// Immutable ForkKey epoch (set once at admission; never Option).
    epoch: u64,
    /// Wall clock for backlog metrics (not Abort eligibility).
    created_at: Instant,
    phase: OpPhase,
    /// Authentic remote death proof only (AbortedReaped / NeverCreated).
    death_proof: Option<ForkOutcome>,
    /// Sticky local-reap instruction (not a death proof).
    local_reap_intent: bool,
    /// Fair retry scheduling.
    next_retry_at: Instant,
    attempts: u32,
}

#[derive(Debug, Clone)]
struct ForgetEntry {
    operation_id: String,
    /// Donor epoch that owned the tombstone; discarded after new-epoch restart.
    epoch: u64,
    attempts: u32,
    next_at: Instant,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LifecyclePhase {
    Healthy,
    Degraded,
    Recovering,
    Stopping,
    Stopped,
}

#[derive(Debug, Clone)]
struct ShutdownResult {
    dirty: bool,
    pending_ops: usize,
    forget_pending: usize,
}

struct Lifecycle {
    phase: LifecyclePhase,
    /// Bumps on each successful new-epoch install.
    generation: u64,
    /// Notifies waiters when Stopping → Stopped (concurrent shutdown join).
    shutdown_done: Option<Arc<Notify>>,
    /// Shared outcome for concurrent shutdown joiners (None until owner finishes).
    shutdown_result: Option<ShutdownResult>,
}

/// Process-wide donor used by every WorkerPool (short and long).
#[derive(Clone)]
pub struct DonorHandle {
    inner: Arc<Mutex<Worker>>,
    /// True when this process successfully booted a fork-capable donor.
    effective: Arc<AtomicBool>,
    /// Cooperative cancel for live `fork_into` + supervisor exit signal.
    shutting_down: Arc<AtomicBool>,
    fork_ops: Arc<AtomicU64>,
    fork_fallbacks: Arc<AtomicU64>,
    /// Negotiated donor epoch (0 = unset; fixed for the donor process session).
    donor_epoch: Arc<AtomicU64>,
    /// Ops that must be aborted/reconciled before cold spawn or Empty.
    pending: Arc<StdMutex<HashMap<String, PendingFork>>>,
    /// Bounded supervised FORGET ledger (queue + inflight, one mutex).
    forget_book: Arc<StdMutex<ForgetBook>>,
    /// Pool/slot appliers registered after pools boot (short + long).
    appliers: Arc<StdMutex<Vec<ForkOutcomeApplier>>>,
    /// Wakes supervisor on abandon / shutdown / owner quiesce.
    wake: Arc<Notify>,
    /// Wakes shutdown waiter when Active count hits zero.
    owners_idle: Arc<Notify>,
    /// Supervisor JoinHandle — only taken/aborted on shutdown (not held by task clone).
    reconciler: Arc<StdMutex<Option<JoinHandle<()>>>>,
    /// Config for degraded → new-epoch donor restart.
    restart_config: Arc<Config>,
    /// Circuit breaker for recover attempts.
    recover_failures: Arc<AtomicU32>,
    /// Total recover attempts (including half-open probes).
    recover_attempts: Arc<AtomicU64>,
    recover_not_before: Arc<StdMutex<Option<Instant>>>,
    /// Single-flight Healthy/Degraded/Recovering/Stopping/Stopped.
    lifecycle: Arc<Mutex<Lifecycle>>,
    /// FORGET entries dropped after exhaustion / epoch retire (actual loss only).
    forget_dropped: Arc<AtomicU64>,
    /// Ledger handoff conflict/capacity while pending retained (fence, not loss).
    forget_handoff_rejected: Arc<AtomicU64>,
    /// Cooperative cancel for live fork_into during dead-epoch retirement (not full shutdown).
    epoch_cancelling: Arc<AtomicBool>,
    /// Set by RecoveringGuard::Drop when lifecycle lock was contended; next lock heals.
    recover_heal: Arc<AtomicBool>,
    /// Generation that recover_heal applies to (avoids healing a newer recovery).
    recover_heal_gen: Arc<AtomicU64>,
    /// Owned shutdown task — caller cancel never aborts this JoinHandle.
    shutdown_task: Arc<StdMutex<Option<JoinHandle<()>>>>,
}

#[derive(Debug, Deserialize)]
struct ForkResponseBody {
    ok: bool,
    #[serde(default)]
    pid: Option<u32>,
    #[serde(default)]
    operation_id: Option<String>,
    #[serde(default)]
    outcome: Option<String>,
    #[serde(default)]
    error: Option<String>,
    #[serde(default)]
    replay: bool,
    #[serde(default)]
    tombstone: bool,
    #[serde(default)]
    epoch: Option<u64>,
    #[serde(default)]
    identity_pinned: Option<bool>,
    #[serde(default)]
    reaped: Option<bool>,
    #[serde(default)]
    degraded: Option<bool>,
    #[serde(default)]
    admit_forks: Option<bool>,
}

#[derive(Debug, Deserialize)]
struct ForkControlBody {
    ok: bool,
    #[serde(default)]
    #[allow(dead_code)]
    error: Option<String>,
    #[serde(default)]
    outcome: Option<String>,
    #[serde(default)]
    reaped: Option<bool>,
    #[serde(default)]
    pid: Option<u32>,
    #[serde(default)]
    acked: Option<bool>,
    #[serde(default)]
    operation_id: Option<String>,
    #[serde(default)]
    epoch: Option<u64>,
    #[serde(default)]
    #[allow(dead_code)]
    tombstone: bool,
    #[serde(default)]
    identity_pinned: Option<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ControlKind {
    Ack,
    Abort,
    Status,
    Pin,
}

/// Fail-closed parse of a control response for a known operation_id.
fn parse_control_outcome(
    expected_op: &str,
    expected_epoch: Option<u64>,
    body: &ForkControlBody,
    kind: ControlKind,
) -> ForkOutcome {
    match body.operation_id.as_deref() {
        Some(op) if op == expected_op => {}
        Some(_) => return ForkOutcome::Unknown,
        None => return ForkOutcome::Unknown, // mandatory op_id
    }
    let Some(epoch) = body.epoch else {
        return ForkOutcome::Unknown;
    };
    if let Some(expected) = expected_epoch {
        if epoch != expected {
            return ForkOutcome::Unknown;
        }
    }
    let Some(raw) = body.outcome.as_deref() else {
        return ForkOutcome::Unknown; // no legacy ok/acked inference
    };
    let outcome = ForkOutcome::from_php(raw);
    match outcome {
        ForkOutcome::Committed => match kind {
            ControlKind::Ack => {
                if body.ok && body.acked == Some(true) {
                    ForkOutcome::Committed
                } else {
                    ForkOutcome::Unknown
                }
            }
            ControlKind::Status => {
                if body.ok {
                    ForkOutcome::Committed
                } else {
                    ForkOutcome::Unknown
                }
            }
            ControlKind::Abort | ControlKind::Pin => ForkOutcome::Unknown,
        },
        ForkOutcome::AbortedReaped => match kind {
            ControlKind::Abort | ControlKind::Status => {
                if body.ok && body.reaped == Some(true) {
                    ForkOutcome::AbortedReaped
                } else {
                    ForkOutcome::Unknown
                }
            }
            ControlKind::Ack | ControlKind::Pin => ForkOutcome::Unknown,
        },
        ForkOutcome::NeverCreated => {
            // Require explicit reaped=true — missing field is Unknown.
            if body.ok && body.reaped == Some(true) {
                ForkOutcome::NeverCreated
            } else {
                ForkOutcome::Unknown
            }
        }
        ForkOutcome::Pending => match kind {
            ControlKind::Pin => {
                // Pin release proof: ok + pending + identity_pinned=false + matching pid.
                if body.ok && body.identity_pinned == Some(false) {
                    ForkOutcome::Pending
                } else {
                    ForkOutcome::Unknown
                }
            }
            ControlKind::Ack | ControlKind::Abort | ControlKind::Status => ForkOutcome::Pending,
        },
        ForkOutcome::Unknown
        | ForkOutcome::DonorDeadUnresolved
        | ForkOutcome::LocalReapRequired => ForkOutcome::Unknown,
    }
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
        let handle = Self {
            inner: Arc::new(Mutex::new(worker)),
            effective: Arc::new(AtomicBool::new(true)),
            shutting_down: Arc::new(AtomicBool::new(false)),
            fork_ops: Arc::new(AtomicU64::new(0)),
            fork_fallbacks: Arc::new(AtomicU64::new(0)),
            donor_epoch: Arc::new(AtomicU64::new(0)),
            pending: Arc::new(StdMutex::new(HashMap::new())),
            forget_book: Arc::new(StdMutex::new(ForgetBook::default())),
            appliers: Arc::new(StdMutex::new(Vec::new())),
            wake: Arc::new(Notify::new()),
            owners_idle: Arc::new(Notify::new()),
            reconciler: Arc::new(StdMutex::new(None)),
            restart_config: Arc::new(config.clone()),
            recover_failures: Arc::new(AtomicU32::new(0)),
            recover_attempts: Arc::new(AtomicU64::new(0)),
            recover_not_before: Arc::new(StdMutex::new(None)),
            lifecycle: Arc::new(Mutex::new(Lifecycle {
                phase: LifecyclePhase::Healthy,
                generation: 1,
                shutdown_done: None,
                shutdown_result: None,
            })),
            forget_dropped: Arc::new(AtomicU64::new(0)),
            forget_handoff_rejected: Arc::new(AtomicU64::new(0)),
            epoch_cancelling: Arc::new(AtomicBool::new(false)),
            recover_heal: Arc::new(AtomicBool::new(false)),
            recover_heal_gen: Arc::new(AtomicU64::new(0)),
            shutdown_task: Arc::new(StdMutex::new(None)),
        };
        if let Err(err) = handle.negotiate_hello().await {
            // Startup transaction: HELLO failure must not leave an orphan donor.
            handle.effective.store(false, Ordering::Relaxed);
            let shutdown_res = {
                let mut donor = handle.inner.lock().await;
                donor.shutdown().await
            };
            if let Err(shutdown_err) = shutdown_res {
                warn!(
                    %shutdown_err,
                    "HELLO failure: graceful donor shutdown incomplete; force killing"
                );
                let mut donor = handle.inner.lock().await;
                if let Err(kill_err) = donor.force_kill_and_reap().await {
                    warn!(%kill_err, "HELLO failure: force kill/reap failed");
                    return Err(err).context(format!(
                        "donor HELLO epoch negotiation; cleanup also failed: {kill_err}"
                    ));
                }
            }
            return Err(err).context("donor HELLO epoch negotiation");
        }
        {
            let donor = handle.inner.lock().await;
            info!(
                sock = %donor.sock_path.display(),
                pid = ?donor.pid(),
                epoch = ?handle.session_epoch(),
                "PHP donor ready (fork scale-up enabled)"
            );
        }
        handle.spawn_reconciler();
        Ok(handle)
    }

    /// Register a pool/slot applier for abandoned-op terminal proofs.
    pub fn register_outcome_applier(&self, applier: ForkOutcomeApplier) {
        self.appliers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(applier);
    }

    /// Transfer unresolved ownership from the live `fork_into` caller to the supervisor.
    fn mark_abandoned(&self, operation_id: &str) {
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(p) = pending.get_mut(operation_id) {
            if p.phase == OpPhase::Active {
                p.phase = OpPhase::Abandoned;
                warn!(
                    %operation_id,
                    slot = %p.slot_key,
                    gen = p.slot_generation,
                    "fork op abandoned to supervisor"
                );
                let active_left = pending.values().any(|x| x.phase == OpPhase::Active);
                drop(pending);
                self.wake.notify_one();
                if !active_left {
                    self.owners_idle.notify_waiters();
                }
            }
        }
    }

    /// Claim one due Abandoned op (Abandoned → Resolving). Fair: oldest due first.
    fn claim_abandoned(&self) -> Option<(String, PendingFork)> {
        let now = Instant::now();
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        let key = pending
            .iter()
            .filter(|(_, p)| p.phase == OpPhase::Abandoned && p.next_retry_at <= now)
            .min_by_key(|(_, p)| (p.next_retry_at, p.created_at))
            .map(|(k, _)| k.clone())?;
        let p = pending.get_mut(&key)?;
        p.phase = OpPhase::Resolving;
        Some((key, p.clone()))
    }

    fn schedule_retry(&self, operation_id: &str, backoff: Duration) {
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(p) = pending.get_mut(operation_id) {
            if p.phase == OpPhase::Resolving {
                p.phase = OpPhase::Abandoned;
                p.attempts = p.attempts.saturating_add(1);
                let capped = backoff.min(Duration::from_secs(5));
                p.next_retry_at = Instant::now() + capped;
            }
        }
    }

    fn store_death_proof(&self, operation_id: &str, outcome: ForkOutcome) {
        if !outcome.is_remote_reap_proof() {
            return;
        }
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(p) = pending.get_mut(operation_id) {
            p.death_proof = Some(outcome);
        }
    }

    fn mark_local_reap_intent(&self, operation_id: &str) {
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(p) = pending.get_mut(operation_id) {
            p.local_reap_intent = true;
        }
    }

    fn active_pending_count(&self) -> usize {
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .filter(|p| p.phase == OpPhase::Active)
            .count()
    }

    fn resolving_pending_count(&self) -> usize {
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .filter(|p| p.phase == OpPhase::Resolving)
            .count()
    }

    fn abandoned_count(&self) -> usize {
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .filter(|p| p.phase == OpPhase::Abandoned)
            .count()
    }

    /// Live fork_into should stop further RPC and hand off via ForkOpGuard.
    fn fork_cancel_requested(&self) -> bool {
        self.shutting_down.load(Ordering::Relaxed)
            || self.epoch_cancelling.load(Ordering::Relaxed)
    }

    async fn wait_owners_quiesced(&self, deadline: Instant) -> bool {
        loop {
            if self.active_pending_count() == 0 {
                return true;
            }
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            let left = deadline.saturating_duration_since(now);
            tokio::select! {
                _ = self.owners_idle.notified() => {}
                _ = tokio::time::sleep(left.min(Duration::from_millis(50))) => {}
            }
        }
    }

    async fn apply_terminal_to_slots(
        &self,
        slot_key: &str,
        gen: u64,
        op: &str,
        outcome: ForkOutcome,
    ) -> ApplyResult {
        let appliers: Vec<ForkOutcomeApplier> = self
            .appliers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if appliers.is_empty() {
            warn!(%op, %slot_key, "reconciler: no slot appliers registered");
            return ApplyResult::OwnerMissing;
        }
        let mut saw_retry = false;
        let mut saw_stale = false;
        let mut saw_missing = false;
        let mut saw_not_mine = false;
        for apply in appliers {
            match apply(slot_key.to_string(), gen, op.to_string(), outcome).await {
                ApplyResult::Applied | ApplyResult::AlreadyApplied => {
                    return ApplyResult::Applied;
                }
                ApplyResult::Retry => saw_retry = true,
                ApplyResult::StaleGeneration => saw_stale = true,
                ApplyResult::OwnerMissing => saw_missing = true,
                ApplyResult::NotMyPool => saw_not_mine = true,
            }
        }
        if saw_retry {
            ApplyResult::Retry
        } else if saw_stale {
            ApplyResult::StaleGeneration
        } else if saw_missing {
            ApplyResult::OwnerMissing
        } else if saw_not_mine {
            ApplyResult::NotMyPool
        } else {
            ApplyResult::OwnerMissing
        }
    }

    async fn reconcile_one(&self, op: &str, snap: &PendingFork) -> bool {
        let mut claim = ResolvingClaimGuard::arm(
            Arc::clone(&self.pending),
            Arc::clone(&self.wake),
            op.to_string(),
        );
        // Fast paths first — avoid donor mutex when proof/NeverSent already known.
        // LocalReapRequired is also sticky: keep driving pidfd/Child reap without
        // re-deriving from donor liveness (and without treating it as cold-safe).
        let out = if let Some(proof) = snap.death_proof.filter(|o| o.is_remote_reap_proof()) {
            proof
        } else if snap.local_reap_intent {
            ForkOutcome::LocalReapRequired
        } else if !snap.fork_sent {
            ForkOutcome::NeverCreated
        } else {
            let donor_alive = {
                let mut donor = self.inner.lock().await;
                donor.is_alive()
            };
            if !donor_alive {
                // Parent death ≠ child death. Never synthesize AbortedReaped (remote proof).
                if snap.child_pid.is_some() {
                    warn!(
                        %op,
                        pid = ?snap.child_pid,
                        "reconciler: donor dead with known child_pid; LocalReapRequired"
                    );
                    ForkOutcome::LocalReapRequired
                } else {
                    warn!(%op, "reconciler: donor dead, PossiblySent without child identity");
                    ForkOutcome::DonorDeadUnresolved
                }
            } else {
                let key = ForkKey::new(snap.epoch, op);
                match self.abort_until_terminal(&key).await {
                    Ok(o) => o,
                    Err(err) => {
                        warn!(%op, %err, "reconciler abort failed");
                        self.schedule_retry(op, Duration::from_millis(200));
                        claim.disarm();
                        return false;
                    }
                }
            }
        };
        // Explicit outcome roles — LocalReapRequired must reach local apply (pidfd/Child).
        // Do NOT gate that path on allows_cold_fallback (PID ≠ death proof).
        match out {
            ForkOutcome::DonorDeadUnresolved | ForkOutcome::Unknown => {
                let _ = self
                    .apply_terminal_to_slots(&snap.slot_key, snap.slot_generation, op, out)
                    .await;
                warn!(%op, ?out, "reconciler: unresolved ownership; quarantine");
                self.schedule_retry(op, Duration::from_millis(500));
                claim.disarm();
                return false;
            }
            ForkOutcome::Pending | ForkOutcome::Committed => {
                warn!(%op, ?out, "reconciler: non-terminal control outcome");
                self.schedule_retry(op, Duration::from_millis(200));
                claim.disarm();
                return false;
            }
            ForkOutcome::AbortedReaped | ForkOutcome::NeverCreated => {
                self.store_death_proof(op, out);
            }
            ForkOutcome::LocalReapRequired => {
                self.mark_local_reap_intent(op);
            }
        }
        match self
            .apply_terminal_to_slots(&snap.slot_key, snap.slot_generation, op, out)
            .await
        {
            r if r.allows_pending_retire() => {
                // Disarm before book→pending transfer so Drop cannot re-lock pending.
                claim.disarm();
                self.transfer_pending_to_forget(op, snap.epoch, snap.fork_sent);
                info!(%op, ?out, "reconciler applied terminal/local-reap to slot");
                true
            }
            ApplyResult::Retry => {
                warn!(%op, ?out, "reconciler: local cleanup retry (pidfd/Child pending)");
                self.schedule_retry(op, Duration::from_millis(100));
                claim.disarm();
                false
            }
            ApplyResult::StaleGeneration | ApplyResult::NotMyPool | ApplyResult::OwnerMissing => {
                // Keep pending + proof; do not retire without local cleanup ledger.
                warn!(%op, ?out, "reconciler: apply not authoritative; keeping pending");
                self.schedule_retry(op, Duration::from_millis(500));
                claim.disarm();
                false
            }
            ApplyResult::Applied | ApplyResult::AlreadyApplied => unreachable!(),
        }
    }

    /// Raise warm-admission fence under the held book mutex (before unlock).
    /// Does **not** increment `forget_dropped` — retained pending is not actual loss.
    /// Logging / handoff_rejected counter happen after locks are dropped via
    /// [`Self::note_warm_conflict_fence`].
    fn raise_warm_conflict_fence(&self) {
        self.epoch_cancelling.store(true, Ordering::SeqCst);
    }

    /// Observability when handoff fails but pending (or ledger) still owns the obligation.
    fn note_warm_conflict_retained(
        &self,
        operation_id: &str,
        epoch: u64,
        reason: &'static str,
    ) {
        self.forget_handoff_rejected
            .fetch_add(1, Ordering::Relaxed);
        warn!(
            %operation_id,
            epoch,
            %reason,
            handoff_rejected = self.forget_handoff_rejected.load(Ordering::Relaxed),
            "FORGET handoff rejected; obligation retained, warm admission fenced (not forget_dropped)"
        );
    }

    /// Handoff failed with no pending/ledger owner for the new entry — actual loss + fence.
    fn note_warm_conflict_orphan_loss(
        &self,
        operation_id: &str,
        epoch: u64,
        reason: &'static str,
    ) {
        self.forget_dropped.fetch_add(1, Ordering::Relaxed);
        warn!(
            %operation_id,
            epoch,
            %reason,
            forget_dropped = self.forget_dropped.load(Ordering::Relaxed),
            "FORGET handoff rejected without owner; counted as actual loss, warm admission fenced"
        );
    }

    /// LOCK ORDER (invariant): `forget_book` then `pending`. Never reverse — ABBA with admission.
    /// Atomically remove pending and convert reservation → queue/deferred/release.
    /// Pending is removed only after a successful ledger transition; conflict keeps pending.
    fn transfer_pending_to_forget(&self, operation_id: &str, epoch: u64, fork_sent: bool) {
        let mut book = self.forget_book.lock().unwrap_or_else(|e| e.into_inner());
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        if !fork_sent {
            pending.remove(operation_id);
            book.release_reservation(operation_id, epoch);
            if book
                .deferred
                .get(operation_id)
                .is_some_and(|e| e.epoch == epoch)
            {
                let removed = book.deferred.remove(operation_id).is_some();
                book.dec_occupied_after_remove(operation_id, removed);
            }
            return;
        }
        let entry = ForgetEntry {
            operation_id: operation_id.to_string(),
            epoch,
            attempts: 0,
            next_at: Instant::now(),
        };
        match book.try_enqueue(entry) {
            Ok(EnqueueOutcome::Queued | EnqueueOutcome::AlreadyPresent) => {
                pending.remove(operation_id);
                drop(pending);
                drop(book);
                self.wake.notify_one();
            }
            Ok(EnqueueOutcome::Deferred) => {
                pending.remove(operation_id);
                warn!(
                    %operation_id,
                    epoch,
                    depth = book.depth(),
                    "forget deferred under book→pending transfer (obligation retained)"
                );
            }
            Ok(EnqueueOutcome::ProvenRetired) => {
                pending.remove(operation_id);
                warn!(
                    %operation_id,
                    epoch,
                    "forget transfer skipped: epoch proven retired"
                );
            }
            Err((
                _e,
                reason @ ("reservation_epoch_mismatch" | "fork_key_conflict" | "capacity"),
            )) => {
                // Keep pending; fence before unlock so admission cannot race past.
                self.raise_warm_conflict_fence();
                drop(pending);
                drop(book);
                self.note_warm_conflict_retained(operation_id, epoch, reason);
            }
            Err((_e, reason)) => {
                // Keep pending — not actual loss.
                self.raise_warm_conflict_fence();
                drop(pending);
                drop(book);
                self.note_warm_conflict_retained(operation_id, epoch, reason);
            }
        }
    }

    /// Enqueue FORGET for a known ForkKey epoch (book only — pending already gone).
    /// Prefer [`Self::transfer_pending_to_forget`] when pending still exists.
    fn enqueue_forget(&self, operation_id: String, epoch: Option<u64>) {
        let Some(epoch) = epoch.filter(|&e| e != 0) else {
            self.forget_dropped.fetch_add(1, Ordering::Relaxed);
            warn!(%operation_id, "forget skipped: missing immutable epoch (obligation lost counted)");
            return;
        };
        let entry = ForgetEntry {
            operation_id: operation_id.clone(),
            epoch,
            attempts: 0,
            next_at: Instant::now(),
        };
        let mut book = self.forget_book.lock().unwrap_or_else(|e| e.into_inner());
        match book.try_enqueue(entry) {
            Ok(EnqueueOutcome::Queued | EnqueueOutcome::AlreadyPresent) => {
                drop(book);
                self.wake.notify_one();
            }
            Ok(EnqueueOutcome::Deferred) => {
                warn!(
                    %operation_id,
                    epoch,
                    depth = book.depth(),
                    "forget enqueue deferred: obligation retained"
                );
            }
            Ok(EnqueueOutcome::ProvenRetired) => {
                warn!(%operation_id, epoch, "forget enqueue skipped: epoch proven retired");
            }
            Err((
                _e,
                reason @ ("reservation_epoch_mismatch" | "fork_key_conflict" | "capacity"),
            )) => {
                // Book-only path: no pending owner — discarded entry is actual loss.
                self.raise_warm_conflict_fence();
                drop(book);
                self.note_warm_conflict_orphan_loss(&operation_id, epoch, reason);
            }
            Err((_e, reason)) => {
                self.raise_warm_conflict_fence();
                drop(book);
                self.note_warm_conflict_orphan_loss(&operation_id, epoch, reason);
            }
        }
    }

    fn forget_pending_count(&self) -> usize {
        self.forget_book
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .depth()
    }

    fn forget_next_due(&self) -> Option<Instant> {
        self.forget_book
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .queue
            .iter()
            .map(|e| e.next_at)
            .min()
    }

    /// Drop forget entries that belonged to a retired epoch.
    fn retire_forget_epoch(&self, retired: u64) {
        let mut book = self.forget_book.lock().unwrap_or_else(|e| e.into_inner());
        let n = book.retire_epoch(retired);
        if n > 0 {
            self.forget_dropped.fetch_add(n as u64, Ordering::Relaxed);
            warn!(retired, dropped = n, "retired forget entries for dead epoch");
        }
    }

    async fn drain_forget_queue(&self, budget: usize) {
        // Claim one-at-a-time so cancel mid-batch cannot orphan unguarded inflight entries.
        for _ in 0..budget {
            let now = Instant::now();
            let ClaimDue { claim, dropped } = {
                let mut book = self.forget_book.lock().unwrap_or_else(|e| e.into_inner());
                // Authoritative active_epoch lives inside the book mutex — no stale snapshot.
                book.claim_due(now)
            };
            if dropped > 0 {
                self.forget_dropped
                    .fetch_add(dropped as u64, Ordering::Relaxed);
            }
            let Some(e) = claim else {
                break;
            };
            let expected_epoch = e.epoch;
            let op = e.operation_id.clone();
            let guard = ForgetClaimGuard::take(
                Arc::clone(&self.forget_book),
                Arc::clone(&self.forget_dropped),
                e,
            );
            // Epoch fence: drop if session moved before RPC.
            if self.session_epoch() != Some(expected_epoch) {
                self.forget_dropped.fetch_add(1, Ordering::Relaxed);
                guard.complete();
                continue;
            }
            let result = self
                .control_op_for_epoch("fork-forget", &op, expected_epoch)
                .await;
            match result {
                Ok(body)
                    if (body.ok || body.tombstone)
                        && body.operation_id.as_deref() == Some(op.as_str())
                        && body.epoch == Some(expected_epoch) =>
                {
                    info!(op = %guard.operation_id(), "supervised fork-forget ok");
                    guard.complete();
                }
                Ok(body) => {
                    self.forget_retry_or_drop(guard, Some(body.ok), None);
                }
                Err(err) => {
                    self.forget_retry_or_drop(guard, None, Some(err));
                }
            }
        }
    }

    fn forget_retry_or_drop(
        &self,
        guard: ForgetClaimGuard,
        semantic_ok: Option<bool>,
        transport_err: Option<anyhow::Error>,
    ) {
        let attempts = guard.next_attempts();
        let op = guard.operation_id().to_string();
        if attempts >= 8 {
            self.forget_dropped.fetch_add(1, Ordering::Relaxed);
            if let Some(err) = transport_err {
                warn!(%op, %err, attempts, "fork-forget exhausted");
            } else {
                warn!(
                    %op,
                    attempts,
                    ok = ?semantic_ok,
                    "fork-forget semantic NACK exhausted"
                );
            }
            guard.complete();
            return;
        }
        let backoff_ms = 100u64
            .saturating_mul(1u64 << attempts.min(4))
            .min(5_000);
        let jitter = (Uuid::new_v4().as_u128() % 50) as u64;
        let next_at = Instant::now() + Duration::from_millis(backoff_ms + jitter);
        if let Some(err) = transport_err {
            warn!(%op, %err, attempt = attempts, "fork-forget retry");
        } else {
            warn!(%op, attempt = attempts, "fork-forget semantic retry");
        }
        guard.defer_retry(attempts, next_at);
    }

    /// Background owner for abandoned ops + supervised forget — never age-Abort of live forks.
    fn spawn_reconciler(&self) {
        let donor = self.clone();
        let handle = tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_millis(200));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            // Fairness: terminal Abort/apply before FORGET; bounded budgets per tick.
            const ABORT_BUDGET: usize = 2;
            const FORGET_BUDGET: usize = 4;
            loop {
                tokio::select! {
                    _ = tick.tick() => {}
                    _ = donor.wake.notified() => {}
                }
                let shutting = donor.shutting_down.load(Ordering::Relaxed);
                for _ in 0..ABORT_BUDGET {
                    let Some((op, snap)) = donor.claim_abandoned() else {
                        break;
                    };
                    let _ = donor.reconcile_one(&op, &snap).await;
                }
                donor.drain_forget_queue(FORGET_BUDGET).await;
                if shutting
                    && donor.active_pending_count() == 0
                    && donor.resolving_pending_count() == 0
                    && donor.abandoned_count() == 0
                    && donor.forget_pending_count() == 0
                {
                    break;
                }
            }
        });
        *self.reconciler.lock().unwrap_or_else(|e| e.into_inner()) = Some(handle);
    }

    /// Monitor path: restore warm admission after degraded, via re-HELLO or new donor epoch.
    /// Single-flight across all pool monitors sharing this handle.
    pub async fn try_recover(&self) -> Result<bool> {
        let recover_gen = loop {
            let mut life = self.lifecycle.lock().await;
            // Heal before phase gate so a cancelled recovery cannot block the next.
            Self::apply_recover_heal(
                &mut life,
                &self.recover_heal,
                &self.recover_heal_gen,
                &self.epoch_cancelling,
            );
            match life.phase {
                LifecyclePhase::Stopping | LifecyclePhase::Stopped | LifecyclePhase::Recovering => {
                    return Ok(false);
                }
                LifecyclePhase::Healthy | LifecyclePhase::Degraded => {}
            }
            if matches!(life.phase, LifecyclePhase::Healthy) && self.is_effective() {
                drop(life);
                let alive = {
                    let mut donor = self.inner.lock().await;
                    donor.is_alive()
                };
                if alive {
                    return Ok(true);
                }
                warn!("donor process dead while still admitted; starting replacement epoch");
                self.effective.store(false, Ordering::Relaxed);
                continue;
            }
            if self.shutting_down.load(Ordering::Relaxed) {
                return Ok(false);
            }
            {
                let gate = self
                    .recover_not_before
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if let Some(t) = *gate {
                    if Instant::now() < t {
                        return Ok(false);
                    }
                }
            }
            let failures = self.recover_failures.load(Ordering::Relaxed);
            if failures >= 5 {
                // Half-open: allow one probe after the cooldown gate expires.
                let mut gate = self
                    .recover_not_before
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                match *gate {
                    Some(t) if Instant::now() < t => return Ok(false),
                    Some(_) => {
                        // Probe window — clear gate for this attempt.
                        *gate = None;
                    }
                    None => {
                        *gate = Some(Instant::now() + Duration::from_secs(60));
                        return Ok(false);
                    }
                }
            }

            life.phase = LifecyclePhase::Recovering;
            break life.generation;
        };
        self.recover_attempts.fetch_add(1, Ordering::Relaxed);
        self.recover_heal.store(false, Ordering::SeqCst);
        self.recover_heal_gen
            .store(recover_gen, Ordering::SeqCst);
        let recovering = RecoveringGuard::new(
            Arc::clone(&self.lifecycle),
            Arc::clone(&self.recover_heal),
            Arc::clone(&self.recover_heal_gen),
            Arc::clone(&self.epoch_cancelling),
            recover_gen,
        );

        let donor_alive = {
            let mut donor = self.inner.lock().await;
            donor.is_alive()
        };
        if self.pending_ops() > 0 || self.active_pending_count() > 0 {
            if donor_alive {
                self.finish_recover_phase(recover_gen, false).await;
                recovering.disarm();
                return Ok(false);
            }
            // Dead donor: do NOT steal Active. Cooperative cancel + join owners first.
            // finalize_dead_epoch_pending (in restart) waits for handoff.
        }

        // First: cheap re-HELLO against the existing donor process.
        if donor_alive {
            match self.negotiate_hello().await {
                Ok(()) => {
                    if self.shutting_down.load(Ordering::Relaxed)
                        || !self.still_recovering(recover_gen).await
                    {
                        self.finish_recover_phase(recover_gen, false).await;
                        recovering.disarm();
                        return Ok(false);
                    }
                    self.effective.store(true, Ordering::Relaxed);
                    self.recover_failures.store(0, Ordering::Relaxed);
                    self.finish_recover_phase(recover_gen, true).await;
                    recovering.disarm();
                    info!(epoch = ?self.session_epoch(), "donor warm admission restored via HELLO");
                    return Ok(true);
                }
                Err(err) => {
                    warn!(%err, "donor re-HELLO failed; attempting new-epoch restart");
                }
            }
        }

        if self.shutting_down.load(Ordering::Relaxed) || !self.still_recovering(recover_gen).await
        {
            self.finish_recover_phase(recover_gen, false).await;
            recovering.disarm();
            return Ok(false);
        }

        match self.restart_donor_process(recover_gen).await {
            Ok(()) => {
                self.recover_failures.store(0, Ordering::Relaxed);
                *self
                    .recover_not_before
                    .lock()
                    .unwrap_or_else(|e| e.into_inner()) = None;
                self.finish_recover_phase(recover_gen, true).await;
                recovering.disarm();
                Ok(true)
            }
            Err(err) => {
                let n = self.recover_failures.fetch_add(1, Ordering::Relaxed) + 1;
                let backoff = Duration::from_secs(2u64.saturating_mul(1u64 << n.min(5)).min(60));
                *self
                    .recover_not_before
                    .lock()
                    .unwrap_or_else(|e| e.into_inner()) = Some(Instant::now() + backoff);
                self.finish_recover_phase(recover_gen, false).await;
                recovering.disarm();
                Err(err).context("donor new-epoch restart failed")
            }
        }
    }

    fn apply_recover_heal(
        life: &mut Lifecycle,
        heal: &AtomicBool,
        heal_gen: &AtomicU64,
        epoch_cancelling: &AtomicBool,
    ) {
        if !heal.load(Ordering::SeqCst) {
            return;
        }
        let gen = heal_gen.load(Ordering::SeqCst);
        if RecoveringGuard::heal_locked(life, gen) {
            heal.store(false, Ordering::SeqCst);
            let _ = epoch_cancelling; // cleared only after owners quiesce
        } else if life.phase != LifecyclePhase::Recovering || life.generation != gen {
            // Stale heal bit for a finished/superseded recovery.
            heal.store(false, Ordering::SeqCst);
        }
    }

    async fn still_recovering(&self, gen: u64) -> bool {
        let mut life = self.lifecycle.lock().await;
        Self::apply_recover_heal(
            &mut life,
            &self.recover_heal,
            &self.recover_heal_gen,
            &self.epoch_cancelling,
        );
        life.phase == LifecyclePhase::Recovering && life.generation == gen
    }

    async fn finish_recover_phase(&self, gen: u64, success: bool) {
        let mut life = self.lifecycle.lock().await;
        Self::apply_recover_heal(
            &mut life,
            &self.recover_heal,
            &self.recover_heal_gen,
            &self.epoch_cancelling,
        );
        if life.phase != LifecyclePhase::Recovering || life.generation != gen {
            return;
        }
        if self.shutting_down.load(Ordering::Relaxed) {
            // Shutdown owns the next transition.
            return;
        }
        if success {
            life.generation = life.generation.saturating_add(1);
            life.phase = LifecyclePhase::Healthy;
            self.epoch_cancelling.store(false, Ordering::Relaxed);
        } else {
            life.phase = LifecyclePhase::Degraded;
            // Clear cancel fence only when no Active owners remain.
            if self.active_pending_count() == 0 {
                self.epoch_cancelling.store(false, Ordering::Relaxed);
            }
        }
    }

    /// After old donor process is proven dead: cancel/join Active owners, then
    /// reconcile Abandoned only. Blocks new-epoch install on unresolved pending.
    async fn finalize_dead_epoch_pending(&self) -> Result<()> {
        self.epoch_cancelling.store(true, Ordering::Relaxed);
        self.effective.store(false, Ordering::Relaxed);
        self.wake.notify_waiters();
        self.owners_idle.notify_waiters();
        let deadline = Instant::now() + Duration::from_secs(8);
        if !self.wait_owners_quiesced(deadline).await {
            self.epoch_cancelling.store(false, Ordering::Relaxed);
            return Err(anyhow!(
                "dead-epoch finalize: Active owners did not quiesce (not stealing Active)"
            ));
        }
        // Owners have Drop'd to Abandoned (or cleared). Drain with local proof rules.
        for _ in 0..64 {
            if Instant::now() >= deadline {
                break;
            }
            let Some((op, snap)) = self.claim_abandoned() else {
                break;
            };
            let _ = self.reconcile_one(&op, &snap).await;
        }
        self.epoch_cancelling.store(false, Ordering::Relaxed);
        if self.active_pending_count() > 0 {
            return Err(anyhow!(
                "dead-epoch finalize unresolved: active={} (block new epoch)",
                self.active_pending_count(),
            ));
        }
        // Abandoned DonorDeadUnresolved ops (no child PID) cannot be proven from
        // a dead donor. Drop them so a replacement donor can install; slots stay
        // quarantined until the monitor Empty's identity-less quarantine.
        let leftover = self.drop_unprovable_dead_epoch_pending();
        if leftover > 0 {
            warn!(
                leftover,
                "dead-epoch leftover pending dropped (unprovable without child identity)"
            );
        }
        Ok(())
    }

    /// After owners quiesced and donor process is dead: drop Abandoned/Resolving
    /// ops that will never get a remote proof (no child_pid, no remote death proof).
    fn drop_unprovable_dead_epoch_pending(&self) -> usize {
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        let before = pending.len();
        pending.retain(|op, snap| {
            let keep = keep_dead_epoch_pending(snap);
            if !keep {
                warn!(
                    %op,
                    phase = ?snap.phase,
                    "dropping unprovable dead-epoch pending (no child identity)"
                );
            }
            keep
        });
        before.saturating_sub(pending.len())
    }

    async fn restart_donor_process(&self, recover_gen: u64) -> Result<()> {
        if self.shutting_down.load(Ordering::Relaxed) || !self.still_recovering(recover_gen).await {
            return Err(anyhow!("donor shutting down"));
        }
        let retired_epoch = self.donor_epoch.load(Ordering::SeqCst);
        {
            let mut donor = self.inner.lock().await;
            if let Err(err) = donor.shutdown().await {
                warn!(%err, "donor restart: graceful shutdown incomplete; force killing");
            }
            if let Err(err) = donor.force_kill_and_reap().await {
                self.effective.store(false, Ordering::Relaxed);
                return Err(err).context(
                    "donor restart blocked: old epoch kill/reap incomplete (dirty, no replacement)",
                );
            }
            if donor.is_alive() || donor.is_quarantined() {
                self.effective.store(false, Ordering::Relaxed);
                return Err(anyhow!(
                    "donor restart blocked: old process still alive or quarantined"
                ));
            }
        }
        if self.shutting_down.load(Ordering::Relaxed) || !self.still_recovering(recover_gen).await {
            return Err(anyhow!("donor shutting down after old epoch retirement"));
        }
        if retired_epoch != 0 {
            self.retire_forget_epoch(retired_epoch);
        }
        // pending==0 is not process-tree clean; after proven donor death, drive
        // local pidfd reap / quarantine. Unresolved blocks new-epoch install.
        self.finalize_dead_epoch_pending()
            .await
            .context("dead-epoch pending unresolved; refusing replacement donor")?;
        self.donor_epoch.store(0, Ordering::SeqCst);
        self.effective.store(false, Ordering::Relaxed);

        let config = &*self.restart_config;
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
        // UUID sock path — never reuse wall-clock millis (collision under rapid restart).
        let id = Uuid::new_v4();
        worker.sock_path = config.sock_dir.join(format!("donor-{id}.sock"));
        if let Err(err) = worker.start().await {
            // Rollback: do not install a failed handle over a cleared slot.
            let _ = worker.force_kill_and_reap().await;
            return Err(err).context("start replacement PHP donor");
        }
        if self.shutting_down.load(Ordering::Relaxed) || !self.still_recovering(recover_gen).await {
            let _ = worker.shutdown().await;
            let _ = worker.force_kill_and_reap().await;
            return Err(anyhow!("donor restart cancelled before install"));
        }
        {
            let mut slot = self.inner.lock().await;
            // Replace only after proven death of previous process (above).
            *slot = worker;
        }
        if let Err(err) = self.negotiate_hello().await {
            // HELLO failed: tear down replacement; leave degraded empty-capable state.
            {
                let mut slot = self.inner.lock().await;
                let _ = slot.shutdown().await;
                let _ = slot.force_kill_and_reap().await;
            }
            self.donor_epoch.store(0, Ordering::SeqCst);
            self.effective.store(false, Ordering::Relaxed);
            return Err(err).context("HELLO after donor restart");
        }
        if self.shutting_down.load(Ordering::Relaxed) || !self.still_recovering(recover_gen).await {
            self.effective.store(false, Ordering::Relaxed);
            return Err(anyhow!("donor restart cancelled after HELLO"));
        }
        self.effective.store(true, Ordering::Relaxed);
        info!(
            epoch = ?self.session_epoch(),
            "donor restarted with new epoch; warm forks re-enabled"
        );
        Ok(())
    }

    async fn negotiate_hello(&self) -> Result<()> {
        let headers = HashMap::new();
        let frame = RequestFrame {
            method: String::new(),
            uri: String::new(),
            headers,
            remote_addr: String::new(),
            body: Vec::new(),
            form: None,
            files: None,
            control: Some("hello".into()),
        };
        let mut donor = self.inner.lock().await;
        let response = match timeout(Duration::from_secs(5), donor.handle(&frame)).await {
            Ok(Ok(response)) => response,
            Ok(Err(err)) => {
                // Drop stream so a restart/shutdown never misassociates a partial response.
                donor.stream = None;
                return Err(err).context("donor HELLO");
            }
            Err(_) => {
                donor.stream = None;
                return Err(anyhow!("donor HELLO timed out"));
            }
        };
        drop(donor);
        if response.status != 200 {
            return Err(anyhow!("donor HELLO status={}", response.status));
        }
        #[derive(Deserialize)]
        struct HelloBody {
            ok: bool,
            epoch: Option<u64>,
            #[serde(default)]
            protocol_version: Option<u32>,
            #[serde(default)]
            degraded: bool,
            #[serde(default)]
            identity_pin: Option<bool>,
            #[serde(default)]
            sigmask: Option<bool>,
            #[serde(default)]
            admit_forks: Option<bool>,
        }
        let body: HelloBody =
            serde_json::from_slice(&response.body).context("parse donor HELLO")?;
        if !body.ok || body.degraded {
            return Err(anyhow!("donor HELLO refused (degraded or not ok)"));
        }
        if body.protocol_version != Some(1) {
            return Err(anyhow!(
                "donor HELLO unsupported protocol_version={:?}",
                body.protocol_version
            ));
        }
        if body.identity_pin != Some(true) {
            return Err(anyhow!("donor HELLO missing identity_pin capability"));
        }
        if body.sigmask != Some(true) {
            return Err(anyhow!("donor HELLO missing sigmask capability"));
        }
        if body.admit_forks != Some(true) {
            return Err(anyhow!("donor HELLO refuse admit_forks"));
        }
        let epoch = body
            .epoch
            .filter(|&e| e != 0)
            .ok_or_else(|| anyhow!("donor HELLO missing/zero epoch"))?;
        self.accept_epoch(epoch)?;
        Ok(())
    }

    fn session_epoch(&self) -> Option<u64> {
        let e = self.donor_epoch.load(Ordering::Relaxed);
        if e == 0 {
            None
        } else {
            Some(e)
        }
    }

    /// Bind or verify donor epoch from a wire response. Epoch 0 is never valid.
    /// Book activation commits first; atomic session publish second — never leave
    /// donor_epoch published without a matching live book generation.
    fn accept_epoch(&self, epoch: u64) -> Result<(), anyhow::Error> {
        if epoch == 0 {
            return Err(anyhow!("donor epoch 0 is invalid"));
        }
        let mut book = self.forget_book.lock().unwrap_or_else(|e| e.into_inner());
        match self.donor_epoch.load(Ordering::SeqCst) {
            0 => {
                book.set_active_epoch(epoch)
                    .map_err(|r| anyhow!("donor epoch activate refused: {r}"))?;
                match self.donor_epoch.compare_exchange(
                    0,
                    epoch,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                ) {
                    Ok(_) => Ok(()),
                    Err(prev) if prev == epoch => Ok(()),
                    Err(prev) => {
                        book.rollback_uncommitted_epoch(epoch);
                        Err(anyhow!(
                            "donor epoch race: wire={epoch} session={prev} (book rolled back)"
                        ))
                    }
                }
            }
            prev if prev == epoch => {
                book.set_active_epoch(epoch)
                    .map_err(|r| anyhow!("donor epoch re-activate refused: {r}"))?;
                Ok(())
            }
            prev => Err(anyhow!("donor epoch mismatch: wire={epoch} session={prev}")),
        }
    }

    /// Envelope: op + non-zero epoch matching the already-negotiated HELLO session.
    fn validate_fork_envelope(
        &self,
        expected_op: &str,
        operation_id: Option<&str>,
        epoch: Option<u64>,
    ) -> Result<u64, anyhow::Error> {
        let Some(session) = self.session_epoch() else {
            return Err(anyhow!("fork envelope: donor session unnegotiated"));
        };
        match operation_id {
            Some(op) if op == expected_op => {}
            _ => return Err(anyhow!("fork envelope: missing/mismatched operation_id")),
        }
        let epoch = epoch
            .filter(|&e| e != 0)
            .ok_or_else(|| anyhow!("fork envelope: missing/zero epoch"))?;
        if epoch != session {
            return Err(anyhow!(
                "fork envelope: epoch mismatch wire={epoch} session={session}"
            ));
        }
        Ok(epoch)
    }

    /// Apply finish; on StaleCompletion force Unknown (never cold fallback).
    /// Unknown that still has an Active pending entry is handed to the supervisor.
    fn finish_propagating(
        &self,
        target: &mut Worker,
        operation_id: &str,
        outcome: ForkOutcome,
    ) -> ForkOutcome {
        let applied = match self.finish_op(target, operation_id, outcome) {
            Ok(()) => outcome,
            Err(err) => {
                warn!(%operation_id, ?outcome, %err, "finish_op StaleCompletion");
                ForkOutcome::Unknown
            }
        };
        if applied == ForkOutcome::Unknown {
            self.mark_abandoned(operation_id);
        }
        applied
    }

    /// finish_propagating + disarm cancel guard (ownership left Active).
    fn finish_and_release_guard(
        &self,
        guard: &mut ForkOpGuard,
        target: &mut Worker,
        operation_id: &str,
        outcome: ForkOutcome,
    ) -> ForkOutcome {
        let applied = self.finish_propagating(target, operation_id, outcome);
        guard.disarm();
        applied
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

    pub fn forget_dropped(&self) -> u64 {
        self.forget_dropped.load(Ordering::Relaxed)
    }

    pub fn forget_handoff_rejected(&self) -> u64 {
        self.forget_handoff_rejected.load(Ordering::Relaxed)
    }

    pub fn recover_failures(&self) -> u32 {
        self.recover_failures.load(Ordering::Relaxed)
    }

    pub fn recover_attempts(&self) -> u64 {
        self.recover_attempts.load(Ordering::Relaxed)
    }

    /// Snapshot for metrics: phase, epoch, pending ages, forget HWM.
    pub fn fork_control_metrics(&self) -> ForkControlMetrics {
        let phase = match self.lifecycle.try_lock() {
            Ok(life) => match life.phase {
                LifecyclePhase::Healthy => "healthy",
                LifecyclePhase::Degraded => "degraded",
                LifecyclePhase::Recovering => "recovering",
                LifecyclePhase::Stopping => "stopping",
                LifecyclePhase::Stopped => "stopped",
            },
            Err(_) => "busy",
        };
        let (active, abandoned, resolving, oldest_ms) = {
            let pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            let now = Instant::now();
            let mut active = 0usize;
            let mut abandoned = 0usize;
            let mut resolving = 0usize;
            let mut oldest: Option<Duration> = None;
            for p in pending.values() {
                match p.phase {
                    OpPhase::Active => active += 1,
                    OpPhase::Abandoned => abandoned += 1,
                    OpPhase::Resolving => resolving += 1,
                }
                let age = now.saturating_duration_since(p.created_at);
                oldest = Some(oldest.map_or(age, |o| o.max(age)));
            }
            (
                active,
                abandoned,
                resolving,
                oldest.map(|d| d.as_millis() as u64).unwrap_or(0),
            )
        };
        let (forget_queued, forget_inflight, forget_hwm) = {
            let book = self.forget_book.lock().unwrap_or_else(|e| e.into_inner());
            (book.queue.len(), book.inflight.len(), book.high_water)
        };
        ForkControlMetrics {
            phase: phase.to_string(),
            epoch: self.session_epoch(),
            pending_active: active,
            pending_abandoned: abandoned,
            pending_resolving: resolving,
            oldest_pending_ms: oldest_ms,
            forget_queued,
            forget_inflight,
            forget_high_water: forget_hwm,
            forget_dropped: self.forget_dropped(),
            forget_handoff_rejected: self.forget_handoff_rejected(),
            recover_failures: self.recover_failures(),
            recover_attempts: self.recover_attempts(),
            epoch_cancelling: self.epoch_cancelling.load(Ordering::Relaxed),
        }
    }

    pub fn pending_ops(&self) -> usize {
        self.pending.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    pub fn record_fallback(&self) {
        self.fork_fallbacks.fetch_add(1, Ordering::Relaxed);
    }

    /// Ask the donor to fork a child listening on `target.sock_path`.
    ///
    /// Returns Ok only after confirmed Committed (ACK or STATUS). Errors carry
    /// whether cold fallback is allowed via [`ForkError`].
    pub async fn fork_into(&self, target: &mut Worker) -> Result<(), ForkError> {
        if !target.spawn_gate.may_spawn() {
            return Err(ForkError::new(
                ForkOutcome::NeverCreated,
                anyhow!("fork refused: pool draining"),
            ));
        }
        if target.quarantine_holds_no_identity() {
            target.clear_failed_attach();
        }
        if target.owns_process() {
            return Err(ForkError::new(
                ForkOutcome::Unknown,
                anyhow!(
                    "fork refused: slot {} still owns a process",
                    target.id
                ),
            ));
        }
        let slot_key = target.slot_key();
        let slot_generation = target.start_generation;
        let operation_id = Uuid::new_v4().to_string();
        let sock = target.sock_path.to_string_lossy().into_owned();
        // Atomic admission fence: book → pending. Read live epoch, reserve, register
        // Active owner under one critical section so retirement cannot clear the reserve
        // between steps. Also refuse if shutdown/cancel fence is raised.
        let (_fork_epoch, key) = {
            let mut book = self.forget_book.lock().unwrap_or_else(|e| e.into_inner());
            let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            if self.shutting_down.load(Ordering::Relaxed)
                || self.epoch_cancelling.load(Ordering::Relaxed)
                || !self.effective.load(Ordering::Relaxed)
            {
                return Err(ForkError::new(
                    ForkOutcome::NeverCreated,
                    anyhow!("fork refused: warm admission closed (shutdown/cancel/ineffective)"),
                ));
            }
            let fork_epoch = match book.active_epoch {
                Some(e) if book.epoch_live(e) => e,
                _ => {
                    return Err(ForkError::new(
                        ForkOutcome::NeverCreated,
                        anyhow!("fork refused: donor session epoch not live in forget book"),
                    ));
                }
            };
            if self.session_epoch() != Some(fork_epoch) {
                return Err(ForkError::new(
                    ForkOutcome::NeverCreated,
                    anyhow!("fork refused: session/book epoch disagree"),
                ));
            }
            if pending.values().any(|p| p.slot_key == slot_key) {
                return Err(ForkError::new(
                    ForkOutcome::Unknown,
                    anyhow!(
                        "fork refused: slot {slot_key} gen={slot_generation} still has unresolved pending fork"
                    ),
                ));
            }
            if let Err(reason) = book.try_reserve(&operation_id, fork_epoch) {
                return Err(ForkError::new(
                    ForkOutcome::NeverCreated,
                    anyhow!("fork refused: forget ledger {reason}; cold fallback"),
                ));
            }
            pending.insert(
                operation_id.clone(),
                PendingFork {
                    operation_id: operation_id.clone(),
                    slot_key: slot_key.clone(),
                    slot_generation,
                    sock: sock.clone(),
                    fork_sent: false,
                    child_pid: None,
                    epoch: fork_epoch,
                    created_at: Instant::now(),
                    phase: OpPhase::Active,
                    death_proof: None,
                    local_reap_intent: false,
                    next_retry_at: Instant::now(),
                    attempts: 0,
                },
            );
            (fork_epoch, ForkKey::new(fork_epoch, operation_id.clone()))
        };
        // Cancel-safe: Drop hands Active→Abandoned if await is cancelled mid-flight.
        let mut op_guard = ForkOpGuard::arm(
            Arc::clone(&self.pending),
            Arc::clone(&self.wake),
            operation_id.clone(),
        );
        // Mark local ownership so cancel/Empty paths see owns_process until resolved.
        target.mark_fork_resolving(&operation_id);

        if self.fork_cancel_requested() {
            self.mark_abandoned(&operation_id);
            op_guard.disarm();
            return Err(ForkError::new(
                ForkOutcome::Unknown,
                anyhow!("fork cancelled: donor shutting down before send"),
            ));
        }

        if let Err(err) = target.cleanup_sock().await {
            // NeverSent: FORK frame was not transmitted — no remote Abort of unknown op.
            if let Err(finish_err) = self.finish_never_sent(target, &operation_id) {
                self.mark_abandoned(&operation_id);
                op_guard.disarm();
                return Err(ForkError::new(
                    ForkOutcome::Unknown,
                    finish_err.context(err.context("cleanup_sock before fork (NeverSent)")),
                ));
            }
            op_guard.disarm();
            return Err(ForkError::new(
                ForkOutcome::NeverCreated,
                err.context("cleanup_sock before fork (NeverSent)"),
            ));
        }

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

        {
            let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(p) = pending.get_mut(&operation_id) {
                p.fork_sent = true;
            }
        }

        if self.fork_cancel_requested() {
            let outcome = self
                .abort_until_terminal(&key)
                .await
                .unwrap_or(ForkOutcome::Unknown);
            let outcome =
                self.finish_and_release_guard(&mut op_guard, target, &operation_id, outcome);
            return Err(ForkError::new(
                outcome,
                anyhow!("fork cancelled: donor shutting down after PossiblySent"),
            ));
        }

        let response = {
            let mut donor = self.inner.lock().await;
            match timeout(Duration::from_secs(10), donor.handle(&frame)).await {
                Ok(Ok(response)) => response,
                Ok(Err(err)) => {
                    donor.stream = None;
                    drop(donor);
                    // PossiblySent: must Abort before any fallback.
                    let outcome = self
                        .abort_until_terminal(&key)
                        .await
                        .unwrap_or(ForkOutcome::Unknown);
                    let outcome = self.finish_and_release_guard(
                        &mut op_guard,
                        target,
                        &operation_id,
                        outcome,
                    );
                    return Err(ForkError::new(
                        if outcome.allows_cold_fallback() {
                            outcome
                        } else {
                            ForkOutcome::Unknown
                        },
                        err.context("donor fork control"),
                    ));
                }
                Err(_) => {
                    donor.stream = None;
                    drop(donor);
                    let outcome = self
                        .abort_until_terminal(&key)
                        .await
                        .unwrap_or(ForkOutcome::Unknown);
                    let outcome = self.finish_and_release_guard(
                        &mut op_guard,
                        target,
                        &operation_id,
                        outcome,
                    );
                    return Err(ForkError::new(
                        outcome,
                        anyhow!("donor fork timed out after 10s (op={operation_id})"),
                    ));
                }
            }
        };

        if response.status != 200 {
            let body = String::from_utf8_lossy(&response.body).into_owned();
            let outcome = self
                .abort_until_terminal(&key)
                .await
                .unwrap_or(ForkOutcome::Unknown);
            let outcome =
                self.finish_and_release_guard(&mut op_guard, target, &operation_id, outcome);
            return Err(ForkError::new(
                outcome,
                anyhow!(
                    "donor fork rejected status={} body={}",
                    response.status,
                    body
                ),
            ));
        }

        let parsed: ForkResponseBody = match serde_json::from_slice(&response.body) {
            Ok(p) => p,
            Err(err) => {
                let outcome = self
                    .abort_until_terminal(&key)
                    .await
                    .unwrap_or(ForkOutcome::Unknown);
                let outcome =
                    self.finish_and_release_guard(&mut op_guard, target, &operation_id, outcome);
                return Err(ForkError::new(
                    outcome,
                    anyhow!(err).context("parse donor fork JSON body"),
                ));
            }
        };

        // Envelope before any outcome trust (including NeverCreated / tombstone).
        if let Err(err) =
            self.validate_fork_envelope(&operation_id, parsed.operation_id.as_deref(), parsed.epoch)
        {
            let outcome = self
                .abort_until_terminal(&key)
                .await
                .unwrap_or(ForkOutcome::Unknown);
            let outcome =
                self.finish_and_release_guard(&mut op_guard, target, &operation_id, outcome);
            return Err(ForkError::new(
                outcome,
                err.context("fork envelope rejected"),
            ));
        }

        // Machine-readable donor health: close new warm admission; keep recovery/reconciler.
        if parsed.degraded == Some(true) || parsed.admit_forks == Some(false) {
            self.effective.store(false, Ordering::Relaxed);
            warn!(
                %operation_id,
                degraded = ?parsed.degraded,
                admit_forks = ?parsed.admit_forks,
                "donor reported degraded/closed admission; warm forks paused"
            );
        }

        // Tombstone replay of FORK must not attach — require terminal proof fields.
        if parsed.tombstone {
            let php_out = match parsed.outcome.as_deref().map(ForkOutcome::from_php) {
                Some(ForkOutcome::AbortedReaped) => ForkOutcome::Unknown,
                Some(ForkOutcome::NeverCreated) if parsed.reaped == Some(true) => {
                    ForkOutcome::NeverCreated
                }
                Some(ForkOutcome::NeverCreated) => ForkOutcome::Unknown,
                Some(ForkOutcome::Committed) => ForkOutcome::Unknown,
                Some(other) => other,
                None => ForkOutcome::Unknown,
            };
            let php_out =
                self.finish_and_release_guard(&mut op_guard, target, &operation_id, php_out);
            return Err(ForkError::new(
                if php_out.allows_cold_fallback() {
                    php_out
                } else {
                    ForkOutcome::Unknown
                },
                anyhow!("donor fork returned terminal tombstone; refusing attach"),
            ));
        }

        if parsed.outcome.as_deref() == Some("never_created") {
            let outcome = if parsed.reaped == Some(true) {
                ForkOutcome::NeverCreated
            } else {
                ForkOutcome::Unknown
            };
            let outcome =
                self.finish_and_release_guard(&mut op_guard, target, &operation_id, outcome);
            return Err(ForkError::new(
                outcome,
                anyhow!(
                    "donor fork never_created: {}",
                    parsed.error.unwrap_or_else(|| "unknown".into())
                ),
            ));
        }

        if !parsed.ok {
            let php_out = parsed
                .outcome
                .as_deref()
                .map(ForkOutcome::from_php)
                .unwrap_or(ForkOutcome::Unknown);
            let outcome = if php_out == ForkOutcome::NeverCreated && parsed.reaped == Some(true) {
                ForkOutcome::NeverCreated
            } else {
                self.abort_until_terminal(&key)
                    .await
                    .unwrap_or(ForkOutcome::Unknown)
            };
            let outcome =
                self.finish_and_release_guard(&mut op_guard, target, &operation_id, outcome);
            return Err(ForkError::new(
                outcome,
                anyhow!(
                    "donor fork failed: {}",
                    parsed.error.unwrap_or_else(|| "unknown".into())
                ),
            ));
        }

        if parsed.outcome.as_deref() != Some("pending") {
            let outcome = self
                .abort_until_terminal(&key)
                .await
                .unwrap_or(ForkOutcome::Unknown);
            let outcome =
                self.finish_and_release_guard(&mut op_guard, target, &operation_id, outcome);
            return Err(ForkError::new(
                outcome,
                anyhow!(
                    "donor fork ok without outcome=pending (got {:?})",
                    parsed.outcome
                ),
            ));
        }

        let Some(pid) = parsed.pid else {
            let outcome = self
                .abort_until_terminal(&key)
                .await
                .unwrap_or(ForkOutcome::Unknown);
            let outcome =
                self.finish_and_release_guard(&mut op_guard, target, &operation_id, outcome);
            return Err(ForkError::new(
                outcome,
                anyhow!("donor fork ok but missing pid"),
            ));
        };

        // Incompatible / old driver without identity pin — refuse before pidfd_open.
        if parsed.identity_pinned != Some(true) {
            let outcome = self
                .abort_until_terminal(&key)
                .await
                .unwrap_or(ForkOutcome::Unknown);
            let outcome =
                self.finish_and_release_guard(&mut op_guard, target, &operation_id, outcome);
            return Err(ForkError::new(
                outcome,
                anyhow!("donor fork missing identity_pinned=true; refusing register"),
            ));
        }

        {
            let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(p) = pending.get_mut(&operation_id) {
                p.child_pid = Some(pid);
            }
        }

        if parsed.replay {
            warn!(
                worker = target.id,
                pid,
                %operation_id,
                "donor returned replay for fork operation_id"
            );
        }

        if self.fork_cancel_requested() {
            let outcome = self
                .abort_until_terminal(&key)
                .await
                .unwrap_or(ForkOutcome::Unknown);
            let outcome =
                self.finish_and_release_guard(&mut op_guard, target, &operation_id, outcome);
            return Err(ForkError::new(
                outcome,
                anyhow!("fork cancelled: donor shutting down before pidfd/PIN"),
            ));
        }

        // REGISTER pidfd while PHP still pins identity, then PIN, then CONNECT, then ACK.
        if let Err(err) = target.register_forked_identity(pid) {
            let outcome = self
                .abort_until_terminal(&key)
                .await
                .unwrap_or(ForkOutcome::Unknown);
            let outcome =
                self.finish_and_release_guard(&mut op_guard, target, &operation_id, outcome);
            return Err(ForkError::new(
                outcome,
                err.context("fork identity register (pidfd) failed"),
            ));
        }

        match self.control_op("fork-pin", &key).await {
            Ok(body) => {
                let pin_out = parse_control_outcome(
                    &operation_id,
                    Some(key.epoch),
                    &body,
                    ControlKind::Pin,
                );
                if pin_out != ForkOutcome::Pending
                    || body.identity_pinned != Some(false)
                    || body.pid != Some(pid)
                {
                    let outcome = self
                        .abort_until_terminal(&key)
                        .await
                        .unwrap_or(pin_out);
                    let outcome = self.finish_and_release_guard(
                        &mut op_guard,
                        target,
                        &operation_id,
                        outcome,
                    );
                    return Err(ForkError::new(
                        if outcome.allows_cold_fallback() {
                            outcome
                        } else {
                            ForkOutcome::Unknown
                        },
                        anyhow!(
                            "fork-pin proof failed (out={pin_out:?} pinned={:?} pid={:?})",
                            body.identity_pinned,
                            body.pid
                        ),
                    ));
                }
                // Child exited under pin — refuse connect of a dead worker.
                if body.reaped == Some(true) {
                    let outcome = self
                        .abort_until_terminal(&key)
                        .await
                        .unwrap_or(ForkOutcome::Unknown);
                    let outcome = self.finish_and_release_guard(
                        &mut op_guard,
                        target,
                        &operation_id,
                        outcome,
                    );
                    return Err(ForkError::new(
                        outcome,
                        anyhow!("fork child exited before pin release / connect"),
                    ));
                }
            }
            Err(err) => {
                let outcome = self
                    .abort_until_terminal(&key)
                    .await
                    .unwrap_or(ForkOutcome::Unknown);
                let outcome =
                    self.finish_and_release_guard(&mut op_guard, target, &operation_id, outcome);
                return Err(ForkError::new(outcome, err.context("fork-pin failed")));
            }
        }

        match target.connect_forked_pending().await {
            Ok(()) => match self.confirm_commit(&key).await {
                Ok(ForkOutcome::Committed) => {
                    if let Err(err) = self.finish_op_committed(target, &operation_id) {
                        self.mark_abandoned(&operation_id);
                        op_guard.disarm();
                        return Err(ForkError::new(
                            ForkOutcome::Unknown,
                            anyhow!("stale committed finish: {err}"),
                        ));
                    }
                    op_guard.disarm();
                    self.fork_ops.fetch_add(1, Ordering::Relaxed);
                    info!(
                        worker = target.id,
                        pid,
                        %operation_id,
                        gen = slot_generation,
                        "warm fork committed"
                    );
                    Ok(())
                }
                commit_err => {
                    let prior = match &commit_err {
                        Ok(o) => *o,
                        Err(e) => e.outcome,
                    };
                    let abort_out = self
                        .abort_until_terminal(&key)
                        .await
                        .unwrap_or(prior);
                    // Propagate applied terminal outcome when token matched; else Unknown.
                    let abort_out = self.finish_and_release_guard(
                        &mut op_guard,
                        target,
                        &operation_id,
                        abort_out,
                    );
                    Err(ForkError::new(
                        abort_out,
                        anyhow!("fork ACK/STATUS not committed (outcome={abort_out:?})"),
                    ))
                }
            },
            Err(err) => {
                let outcome = self
                    .abort_until_terminal(&key)
                    .await
                    .unwrap_or(ForkOutcome::Unknown);
                let outcome =
                    self.finish_and_release_guard(&mut op_guard, target, &operation_id, outcome);
                Err(ForkError::new(outcome, err.context("fork connect failed")))
            }
        }
    }

    fn expected_child_pid(&self, operation_id: &str) -> Option<u32> {
        let pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        pending.get(operation_id).and_then(|p| p.child_pid)
    }

    /// Reject wire proof when PID disagrees with the owned pending child.
    fn pid_matches_pending(&self, operation_id: &str, body_pid: Option<u32>) -> bool {
        match (self.expected_child_pid(operation_id), body_pid) {
            (Some(expected), Some(got)) => expected == got,
            (None, _) => true, // NeverCreated / pre-pid paths
            (Some(_), None) => false,
        }
    }

    async fn confirm_commit(&self, key: &ForkKey) -> Result<ForkOutcome, ForkError> {
        let operation_id = key.operation_id.as_str();
        match self.control_op("fork-ack", key).await {
            Ok(body) => {
                let outcome = parse_control_outcome(
                    operation_id,
                    Some(key.epoch),
                    &body,
                    ControlKind::Ack,
                );
                if outcome == ForkOutcome::Committed {
                    if !self.pid_matches_pending(operation_id, body.pid) {
                        return Err(ForkError::new(
                            ForkOutcome::Unknown,
                            anyhow!(
                                "fork-ack pid mismatch expected={:?} got={:?}",
                                self.expected_child_pid(operation_id),
                                body.pid
                            ),
                        ));
                    }
                    return Ok(ForkOutcome::Committed);
                }
                match self.control_op("fork-status", key).await {
                    Ok(st) => {
                        let st_out = parse_control_outcome(
                            operation_id,
                            Some(key.epoch),
                            &st,
                            ControlKind::Status,
                        );
                        if st_out == ForkOutcome::Committed {
                            if !self.pid_matches_pending(operation_id, st.pid) {
                                return Err(ForkError::new(
                                    ForkOutcome::Unknown,
                                    anyhow!(
                                        "fork-status pid mismatch expected={:?} got={:?}",
                                        self.expected_child_pid(operation_id),
                                        st.pid
                                    ),
                                ));
                            }
                            return Ok(ForkOutcome::Committed);
                        }
                        Err(ForkError::new(
                            st_out,
                            anyhow!("fork ACK not committed; status={st_out:?}"),
                        ))
                    }
                    Err(e) => Err(ForkError::new(
                        ForkOutcome::Unknown,
                        e.context("fork-status after failed ACK"),
                    )),
                }
            }
            Err(err) => match self.control_op("fork-status", key).await {
                Ok(st) => {
                    let st_out = parse_control_outcome(
                        operation_id,
                        Some(key.epoch),
                        &st,
                        ControlKind::Status,
                    );
                    if st_out == ForkOutcome::Committed {
                        if !self.pid_matches_pending(operation_id, st.pid) {
                            return Err(ForkError::new(
                                ForkOutcome::Unknown,
                                anyhow!(
                                    "fork-status pid mismatch expected={:?} got={:?}",
                                    self.expected_child_pid(operation_id),
                                    st.pid
                                ),
                            ));
                        }
                        return Ok(ForkOutcome::Committed);
                    }
                    Err(ForkError::new(
                        st_out,
                        err.context(format!("fork-ack failed; status={st_out:?}")),
                    ))
                }
                Err(st_err) => Err(ForkError::new(
                    ForkOutcome::Unknown,
                    err.context(format!("fork-ack and status failed: {st_err}")),
                )),
            },
        }
    }

    /// Retry Abort until terminal remote proof or Unknown.
    async fn abort_until_terminal(&self, key: &ForkKey) -> Result<ForkOutcome, anyhow::Error> {
        let mut last = ForkOutcome::Unknown;
        for _ in 0..3 {
            match self.control_op("fork-abort", key).await {
                Ok(body) => {
                    last = parse_control_outcome(
                        &key.operation_id,
                        Some(key.epoch),
                        &body,
                        ControlKind::Abort,
                    );
                    // STATUS-style committed on abort response is Unknown from parser;
                    // if PHP returns committed tombstone via abort, treat as no cold.
                    if body.outcome.as_deref() == Some("committed") {
                        return Ok(ForkOutcome::Unknown);
                    }
                    // Only authentic remote proofs end abort retries (not LocalReapRequired).
                    if last.is_remote_reap_proof() {
                        return Ok(last);
                    }
                }
                Err(err) => {
                    warn!(%err, op = %key.operation_id, "fork-abort attempt failed");
                    last = ForkOutcome::Unknown;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Ok(last)
    }

    /// Complete a committed warm attach + FORGET handoff.
    ///
    /// `Ok` means pending retired (queued, deferred, or proven-retired). `Err` means
    /// StaleCompletion **or** ledger conflict/capacity with pending retained and warm
    /// fenced — caller must not treat that as clean `fork_ops++`.
    fn finish_op_committed(
        &self,
        target: &mut Worker,
        operation_id: &str,
    ) -> Result<(), anyhow::Error> {
        let slot_key = target.slot_key();
        // book → pending (same order as admission).
        let mut book = self.forget_book.lock().unwrap_or_else(|e| e.into_inner());
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        let Some(p) = pending.get(operation_id) else {
            return Err(anyhow!(
                "StaleCompletion: missing pending for committed op={operation_id}"
            ));
        };
        if p.slot_key != slot_key {
            return Err(anyhow!(
                "StaleCompletion: slot_key mismatch pending={} target={slot_key}",
                p.slot_key
            ));
        }
        if p.slot_generation != target.start_generation {
            return Err(anyhow!(
                "StaleCompletion: gen mismatch pending={} target={} op={operation_id}",
                p.slot_generation,
                target.start_generation
            ));
        }
        if target.fork_op() != Some(operation_id) {
            return Err(anyhow!(
                "StaleCompletion: fork_op mismatch on commit op={operation_id}"
            ));
        }
        let forget_epoch = p.epoch;
        let entry = ForgetEntry {
            operation_id: operation_id.to_string(),
            epoch: forget_epoch,
            attempts: 0,
            next_at: Instant::now(),
        };
        match book.try_enqueue(entry) {
            Ok(EnqueueOutcome::Queued | EnqueueOutcome::AlreadyPresent) => {
                let _ = target.clear_fork_resolving_only(operation_id);
                pending.remove(operation_id);
                drop(pending);
                drop(book);
                self.wake.notify_one();
                Ok(())
            }
            Ok(EnqueueOutcome::Deferred) => {
                let _ = target.clear_fork_resolving_only(operation_id);
                pending.remove(operation_id);
                warn!(%operation_id, epoch = forget_epoch, "commit forget deferred");
                Ok(())
            }
            Ok(EnqueueOutcome::ProvenRetired) => {
                let _ = target.clear_fork_resolving_only(operation_id);
                pending.remove(operation_id);
                warn!(%operation_id, epoch = forget_epoch, "commit forget skipped: epoch proven retired");
                Ok(())
            }
            Err((
                _e,
                reason @ ("reservation_epoch_mismatch" | "fork_key_conflict" | "capacity"),
            )) => {
                self.raise_warm_conflict_fence();
                drop(pending);
                drop(book);
                self.note_warm_conflict_retained(operation_id, forget_epoch, reason);
                Err(anyhow!(
                    "forget handoff {reason} on commit op={operation_id}; pending retained, warm fenced"
                ))
            }
            Err((_e, reason)) => {
                self.raise_warm_conflict_fence();
                drop(pending);
                drop(book);
                self.note_warm_conflict_retained(operation_id, forget_epoch, reason);
                Err(anyhow!(
                    "forget handoff rejected ({reason}) on commit op={operation_id}; pending retained"
                ))
            }
        }
    }

    /// Local NeverSent only: pending exists, fork_sent=false, matching token.
    fn finish_never_sent(
        &self,
        target: &mut Worker,
        operation_id: &str,
    ) -> Result<(), anyhow::Error> {
        let slot_key = target.slot_key();
        // book → pending.
        let mut book = self.forget_book.lock().unwrap_or_else(|e| e.into_inner());
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        let Some(p) = pending.get(operation_id) else {
            return Err(anyhow!(
                "StaleCompletion: missing pending for NeverSent op={operation_id}"
            ));
        };
        if p.fork_sent {
            return Err(anyhow!(
                "StaleCompletion: Cannot classify as NeverSent after fork_sent"
            ));
        }
        if p.slot_key != slot_key || p.slot_generation != target.start_generation {
            return Err(anyhow!(
                "StaleCompletion: token mismatch on NeverSent op={operation_id}"
            ));
        }
        if target.fork_op() != Some(operation_id) {
            return Err(anyhow!(
                "StaleCompletion: fork_op mismatch on NeverSent op={operation_id}"
            ));
        }
        let never_epoch = p.epoch;
        pending.remove(operation_id);
        book.release_reservation(operation_id, never_epoch);
        if book
            .deferred
            .get(operation_id)
            .is_some_and(|e| e.epoch == never_epoch)
        {
            let removed = book.deferred.remove(operation_id).is_some();
            book.dec_occupied_after_remove(operation_id, removed);
        }
        target.clear_failed_attach();
        Ok(())
    }

    /// Apply abort/failure terminal outcome when the token still matches.
    /// Committed must use [`Self::finish_op_committed`] — never here.
    /// Returns Err(StaleCompletion) without mutating pending/worker/socket/metrics.
    fn finish_op(
        &self,
        target: &mut Worker,
        operation_id: &str,
        outcome: ForkOutcome,
    ) -> Result<(), anyhow::Error> {
        if matches!(outcome, ForkOutcome::Committed) {
            return Err(anyhow!(
                "StaleCompletion: Committed forbidden in abort-finisher op={operation_id}"
            ));
        }
        let slot_key = target.slot_key();
        // Only remote proofs retire pending here; LocalReapRequired stays until local apply.
        let terminal = outcome.is_remote_reap_proof();
        if terminal {
            // book → pending transfer (never pending→book).
            let mut book = self.forget_book.lock().unwrap_or_else(|e| e.into_inner());
            let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            let Some(p) = pending.get(operation_id) else {
                return Err(anyhow!(
                    "StaleCompletion: missing pending for op={operation_id} outcome={outcome:?}"
                ));
            };
            if p.slot_key != slot_key {
                return Err(anyhow!(
                    "StaleCompletion: slot_key mismatch pending={} target={slot_key}",
                    p.slot_key
                ));
            }
            if p.slot_generation != target.start_generation {
                return Err(anyhow!(
                    "StaleCompletion: gen mismatch pending={} target={} op={operation_id}",
                    p.slot_generation,
                    target.start_generation
                ));
            }
            if target.fork_op() != Some(operation_id) {
                return Err(anyhow!(
                    "StaleCompletion: fork_op mismatch op={operation_id} have={:?}",
                    target.fork_op()
                ));
            }
            let forget_epoch = p.epoch;
            let entry = ForgetEntry {
                operation_id: operation_id.to_string(),
                epoch: forget_epoch,
                attempts: 0,
                next_at: Instant::now(),
            };
            match book.try_enqueue(entry) {
                Ok(EnqueueOutcome::Queued | EnqueueOutcome::AlreadyPresent) => {
                    pending.remove(operation_id);
                    target.clear_failed_attach();
                    drop(pending);
                    drop(book);
                    self.wake.notify_one();
                    return Ok(());
                }
                Ok(EnqueueOutcome::Deferred) => {
                    pending.remove(operation_id);
                    target.clear_failed_attach();
                    warn!(%operation_id, epoch = forget_epoch, "abort forget deferred");
                    return Ok(());
                }
                Ok(EnqueueOutcome::ProvenRetired) => {
                    pending.remove(operation_id);
                    target.clear_failed_attach();
                    warn!(%operation_id, epoch = forget_epoch, "abort forget skipped: epoch proven retired");
                    return Ok(());
                }
                Err((
                    _e,
                    reason @ ("reservation_epoch_mismatch" | "fork_key_conflict" | "capacity"),
                )) => {
                    self.raise_warm_conflict_fence();
                    drop(pending);
                    drop(book);
                    self.note_warm_conflict_retained(operation_id, forget_epoch, reason);
                    return Err(anyhow!(
                        "forget handoff {reason} on abort op={operation_id}; pending retained, warm fenced"
                    ));
                }
                Err((_e, reason)) => {
                    self.raise_warm_conflict_fence();
                    drop(pending);
                    drop(book);
                    self.note_warm_conflict_retained(operation_id, forget_epoch, reason);
                    return Err(anyhow!(
                        "forget handoff rejected ({reason}) on abort op={operation_id}; pending retained"
                    ));
                }
            }
        }
        // Non-terminal: pending-only (no book) — no ABBA.
        {
            let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            let Some(p) = pending.get_mut(operation_id) else {
                return Err(anyhow!(
                    "StaleCompletion: missing pending for op={operation_id} outcome={outcome:?}"
                ));
            };
            if p.slot_key != slot_key
                || p.slot_generation != target.start_generation
                || target.fork_op() != Some(operation_id)
            {
                return Err(anyhow!(
                    "StaleCompletion: token mismatch op={operation_id} outcome={outcome:?}"
                ));
            }
            if outcome.requires_local_reap() {
                p.local_reap_intent = true;
            }
        }
        target.quarantine_failed_attach(Some(operation_id));
        Ok(())
    }

    async fn control_op(&self, control: &str, key: &ForkKey) -> Result<ForkControlBody> {
        self.control_op_for_epoch(control, &key.operation_id, key.epoch)
            .await
    }

    /// Control RPC fenced to a specific donor epoch (re-check under connection lock).
    async fn control_op_for_epoch(
        &self,
        control: &str,
        operation_id: &str,
        expected_epoch: u64,
    ) -> Result<ForkControlBody> {
        if self.session_epoch() != Some(expected_epoch) {
            return Err(anyhow!(
                "donor {control} refused: epoch mismatch want={expected_epoch} have={:?}",
                self.session_epoch()
            ));
        }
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
        if self.session_epoch() != Some(expected_epoch) {
            return Err(anyhow!(
                "donor {control} refused under lock: epoch changed want={expected_epoch}"
            ));
        }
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
        drop(donor);
        let parsed: ForkControlBody = serde_json::from_slice(&response.body)
            .context(format!("parse donor {control} JSON"))?;
        if response.status != 200 && response.status != 409 && response.status != 404 {
            return Err(anyhow!(
                "donor {control} status={} body={}",
                response.status,
                String::from_utf8_lossy(&response.body)
            ));
        }
        let Some(ep) = parsed.epoch else {
            return Err(anyhow!("donor {control} response missing required epoch"));
        };
        if ep != expected_epoch {
            return Err(anyhow!(
                "donor {control} response epoch {ep} != expected {expected_epoch}"
            ));
        }
        if parsed.operation_id.as_deref() != Some(operation_id) {
            return Err(anyhow!(
                "donor {control} response op mismatch want={operation_id} got={:?}",
                parsed.operation_id
            ));
        }
        Ok(parsed)
    }

    pub async fn shutdown(&self) -> Result<(), anyhow::Error> {
        self.shutdown_with_deadline(Instant::now() + Duration::from_secs(15))
            .await
    }

    /// Absolute-deadline shutdown; concurrent callers join the same completion.
    /// Cancelling a waiter never cancels the owner; all callers see the same result.
    /// Join-deadline shutdown; an owned task owns the work budget.
    /// Cancelling a waiter never cancels the owner; all callers see the same result.
    pub async fn shutdown_with_deadline(&self, join_deadline: Instant) -> Result<(), anyhow::Error> {
        let done = {
            let left = join_deadline.saturating_duration_since(Instant::now());
            let mut life = match timeout(left.max(Duration::from_millis(1)), self.lifecycle.lock())
                .await
            {
                Ok(life) => life,
                Err(_) => {
                    return Err(anyhow!("donor shutdown timed out acquiring lifecycle lock"));
                }
            };
            Self::apply_recover_heal(
                &mut life,
                &self.recover_heal,
                &self.recover_heal_gen,
                &self.epoch_cancelling,
            );
            match life.phase {
                LifecyclePhase::Stopped => {
                    return match &life.shutdown_result {
                        Some(r) if !r.dirty && r.pending_ops == 0 && r.forget_pending == 0 => {
                            Ok(())
                        }
                        Some(_) => Err(anyhow!("donor shutdown previously unclean")),
                        None => Err(anyhow!("donor shutdown missing shared result")),
                    };
                }
                LifecyclePhase::Stopping => {
                    let done = life
                        .shutdown_done
                        .clone()
                        .unwrap_or_else(|| Arc::new(Notify::new()));
                    life.shutdown_done = Some(Arc::clone(&done));
                    done
                }
                LifecyclePhase::Healthy
                | LifecyclePhase::Degraded
                | LifecyclePhase::Recovering => {
                    let done = Arc::new(Notify::new());
                    life.phase = LifecyclePhase::Stopping;
                    life.shutdown_done = Some(Arc::clone(&done));
                    life.shutdown_result = None;
                    let owner = self.clone();
                    let done_n = Arc::clone(&done);
                    // Absolute work budget independent of any caller's join deadline/cancel.
                    let work_deadline = Instant::now() + Duration::from_secs(15);
                    let owner_task = {
                        let owner = owner.clone();
                        let done_n = Arc::clone(&done_n);
                        tokio::spawn(async move {
                            let result = owner.execute_shutdown(work_deadline).await;
                            owner.publish_shutdown_result_once(result).await;
                            done_n.notify_waiters();
                        })
                    };
                    // Supervisor: JoinError / panic before publish → guaranteed dirty Stopped.
                    let handle = {
                        let owner = owner.clone();
                        let done_n = Arc::clone(&done_n);
                        tokio::spawn(async move {
                            match owner_task.await {
                                Ok(()) => {}
                                Err(err) => {
                                    warn!(%err, "shutdown owner JoinError; publishing dirty");
                                    owner
                                        .publish_shutdown_result_once(ShutdownResult {
                                            dirty: true,
                                            pending_ops: usize::MAX,
                                            forget_pending: usize::MAX,
                                        })
                                        .await;
                                    done_n.notify_waiters();
                                }
                            }
                        })
                    };
                    *self
                        .shutdown_task
                        .lock()
                        .unwrap_or_else(|e| e.into_inner()) = Some(handle);
                    done
                }
            }
        };
        {
            let left = join_deadline.saturating_duration_since(Instant::now());
            match timeout(left.max(Duration::from_millis(1)), self.lifecycle.lock()).await {
                Ok(mut life) => {
                    if life.phase == LifecyclePhase::Stopping {
                        life.shutdown_done = Some(Arc::clone(&done));
                    }
                }
                Err(_) => return Err(anyhow!("donor shutdown join timed out (lifecycle lock)")),
            }
        }
        loop {
            let notified = done.notified();
            tokio::pin!(notified);
            {
                let left = join_deadline.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    return Err(anyhow!("donor shutdown join timed out"));
                }
                let life = match timeout(left, self.lifecycle.lock()).await {
                    Ok(life) => life,
                    Err(_) => return Err(anyhow!("donor shutdown join timed out (lifecycle lock)")),
                };
                if life.phase == LifecyclePhase::Stopped {
                    return match &life.shutdown_result {
                        Some(r) if !r.dirty && r.pending_ops == 0 && r.forget_pending == 0 => {
                            Ok(())
                        }
                        Some(_) => Err(anyhow!("donor shutdown joined unclean")),
                        None => Err(anyhow!("donor shutdown missing shared result")),
                    };
                }
            }
            let left = join_deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(anyhow!("donor shutdown join timed out"));
            }
            match timeout(left, notified).await {
                Ok(()) => {}
                Err(_) => return Err(anyhow!("donor shutdown join timed out")),
            }
        }
    }

    /// Write Stopped+result under an already-held lifecycle mutex. Returns true if
    /// this call published (false if a prior publisher won).
    fn apply_shutdown_result(life: &mut Lifecycle, result: ShutdownResult) -> bool {
        if life.shutdown_result.is_some() {
            if life.phase != LifecyclePhase::Stopped {
                life.phase = LifecyclePhase::Stopped;
            }
            return false;
        }
        life.phase = LifecyclePhase::Stopped;
        life.shutdown_result = Some(result);
        if let Some(n) = life.shutdown_done.take() {
            n.notify_waiters();
        }
        true
    }

    /// Publish Stopped exactly once. Lifecycle mutex is the sole linearization point —
    /// never set a side-channel flag before the write (cancel between CAS and lock
    /// would leave Stopping with no result).
    async fn publish_shutdown_result_once(&self, result: ShutdownResult) {
        let mut life = self.lifecycle.lock().await;
        let _ = Self::apply_shutdown_result(&mut life, result);
    }

    /// Owned shutdown body — returns result; caller/supervisor publishes exactly once.
    async fn execute_shutdown(&self, deadline: Instant) -> ShutdownResult {
        // Close warm admission; signal live fork_into to cooperatively stop.
        // Ownership of lifecycle: recover must observe shutting_down / Stopping.
        self.effective.store(false, Ordering::Relaxed);
        self.shutting_down.store(true, Ordering::Relaxed);
        self.wake.notify_waiters();
        self.owners_idle.notify_waiters();

        let mut dirty = false;
        // Quiesce Active owners before any Abort / control RPC.
        if !self.wait_owners_quiesced(deadline).await {
            dirty = true;
            warn!(
                active = self.active_pending_count(),
                "donor shutdown: Active owners did not quiesce before deadline; skipping control-plane drain"
            );
        }

        // Stop supervisor: abort on timeout, always join (no detached task).
        let handle = self
            .reconciler
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(mut handle) = handle {
            let left = deadline.saturating_duration_since(Instant::now());
            match timeout(left.max(Duration::from_millis(1)), &mut handle).await {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    warn!(%err, "donor reconciler join failed");
                    dirty = true;
                }
                Err(_) => {
                    warn!("donor reconciler timed out; aborting task");
                    handle.abort();
                    match handle.await {
                        Ok(()) => {}
                        Err(err) if err.is_cancelled() => {}
                        Err(err) => {
                            warn!(%err, "donor reconciler abort join failed");
                            dirty = true;
                        }
                    }
                }
            }
        }

        // Only run Abort/FORGET drain if owners quiesced — otherwise dirty force-kill.
        // Terminal Abort/apply before FORGET (same fairness as reconciler).
        if !dirty {
            while Instant::now() < deadline {
                let Some((op, snap)) = self.claim_abandoned() else {
                    self.drain_forget_queue(4).await;
                    if self.forget_pending_count() == 0 {
                        break;
                    }
                    // Wait for next due forget instead of busy-spin.
                    if let Some(next) = self.forget_next_due() {
                        let wait = next.saturating_duration_since(Instant::now());
                        let left = deadline.saturating_duration_since(Instant::now());
                        tokio::time::sleep(wait.min(left).min(Duration::from_millis(50))).await;
                    } else {
                        break;
                    }
                    continue;
                };
                let left = deadline.saturating_duration_since(Instant::now());
                match timeout(left.max(Duration::from_millis(1)), self.reconcile_one(&op, &snap))
                    .await
                {
                    Ok(true) => {}
                    Ok(false) => dirty = true,
                    Err(_) => {
                        dirty = true;
                        break;
                    }
                }
                self.drain_forget_queue(2).await;
            }
        }
        if self.active_pending_count() > 0
            || self.resolving_pending_count() > 0
            || self.pending_ops() > 0
            || self.forget_pending_count() > 0
        {
            dirty = true;
            warn!(
                pending = self.pending_ops(),
                active = self.active_pending_count(),
                resolving = self.resolving_pending_count(),
                forget = self.forget_pending_count(),
                "donor shutdown: unresolved fork ownership remains"
            );
        }

        let left = deadline.saturating_duration_since(Instant::now());
        if dirty {
            // No competing control RPC after dirty quiesce timeout — escalate kill only.
            let kill_res = timeout(left.max(Duration::from_millis(1)), async {
                let mut donor = self.inner.lock().await;
                donor.force_kill_and_reap().await
            })
            .await;
            if !matches!(kill_res, Ok(Ok(()))) {
                warn!("donor dirty shutdown: force kill incomplete or timed out");
                dirty = true;
            }
        } else {
            let shutdown_res = timeout(left.max(Duration::from_millis(1)), async {
                let mut donor = self.inner.lock().await;
                donor.shutdown().await
            })
            .await;
            match shutdown_res {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    warn!(%err, "donor worker shutdown incomplete");
                    dirty = true;
                }
                Err(_) => {
                    warn!("donor worker shutdown timed out");
                    dirty = true;
                    let escalate = deadline.saturating_duration_since(Instant::now());
                    let kill_res = timeout(escalate.max(Duration::from_millis(1)), async {
                        let mut donor = self.inner.lock().await;
                        donor.force_kill_and_reap().await
                    })
                    .await;
                    if !matches!(kill_res, Ok(Ok(()))) {
                        warn!("donor force kill after shutdown timeout failed");
                    }
                }
            }
        }

        ShutdownResult {
            dirty: dirty || self.pending_ops() > 0 || self.forget_pending_count() > 0,
            pending_ops: self.pending_ops(),
            forget_pending: self.forget_pending_count(),
        }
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

/// Error from warm fork that carries whether cold fallback is allowed.
#[derive(Debug)]
pub struct ForkError {
    pub outcome: ForkOutcome,
    pub source: anyhow::Error,
}

impl ForkError {
    fn new(outcome: ForkOutcome, source: anyhow::Error) -> Self {
        Self { outcome, source }
    }
}

impl std::fmt::Display for ForkError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} (outcome={:?})", self.source, self.outcome)
    }
}

impl std::error::Error for ForkError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source.source()
    }
}

/// Boot `target` via warm fork when donor is effective; otherwise cold spawn.
///
/// Cold fallback after AbortedReaped / NeverCreated, or after donor-death with
/// no child identity (slot does not own a process).
pub async fn start_worker(target: &mut Worker, donor: &Option<DonorHandle>) -> Result<()> {
    if let Some(donor) = donor {
        if donor.is_effective() {
            match donor.fork_into(target).await {
                Ok(()) => return Ok(()),
                Err(ForkError { outcome, source }) => {
                    warn!(
                        worker = target.id,
                        ?outcome,
                        err = %source,
                        "warm fork failed"
                    );
                    let donor_dead_safe_cold = matches!(outcome, ForkOutcome::DonorDeadUnresolved)
                        && !target.owns_process();
                    if (!outcome.allows_cold_fallback() && !donor_dead_safe_cold)
                        || target.owns_process()
                    {
                        return Err(anyhow!(
                            "warm fork outcome={outcome:?} refuses cold spawn: {source}"
                        ));
                    }
                    warn!(
                        worker = target.id,
                        ?outcome,
                        "warm fork terminal/unprovable; falling back to cold spawn"
                    );
                    donor.record_fallback();
                }
            }
        }
    }
    target.start().await
}

/// Pending ops that still have a child identity or Active owner must survive
/// donor death; identity-less Abandoned/Resolving ops never get a remote proof.
fn keep_dead_epoch_pending(snap: &PendingFork) -> bool {
    snap.child_pid.is_some()
        || snap.local_reap_intent
        || snap.death_proof.is_some()
        || snap.phase == OpPhase::Active
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fork_op_guard_drop_abandons_active() {
        let pending = Arc::new(StdMutex::new(HashMap::new()));
        let wake = Arc::new(Notify::new());
        let op = "op-1".to_string();
        pending.lock().unwrap().insert(
            op.clone(),
            PendingFork {
                operation_id: op.clone(),
                slot_key: "worker:0".into(),
                slot_generation: 1,
                sock: "/tmp/x".into(),
                fork_sent: true,
                child_pid: Some(42),
                epoch: 1,
                created_at: Instant::now(),
                phase: OpPhase::Active,
                death_proof: None,
                local_reap_intent: false,
                next_retry_at: Instant::now(),
                attempts: 0,
            },
        );
        {
            let _guard = ForkOpGuard::arm(Arc::clone(&pending), Arc::clone(&wake), op.clone());
            // Drop without disarm → Abandoned
        }
        let phase = pending.lock().unwrap().get(&op).unwrap().phase;
        assert_eq!(phase, OpPhase::Abandoned);
    }

    #[test]
    fn fork_op_guard_disarm_leaves_active() {
        let pending = Arc::new(StdMutex::new(HashMap::new()));
        let wake = Arc::new(Notify::new());
        let op = "op-2".to_string();
        pending.lock().unwrap().insert(
            op.clone(),
            PendingFork {
                operation_id: op.clone(),
                slot_key: "worker:0".into(),
                slot_generation: 1,
                sock: "/tmp/x".into(),
                fork_sent: false,
                child_pid: None,
                epoch: 1,
                created_at: Instant::now(),
                phase: OpPhase::Active,
                death_proof: None,
                local_reap_intent: false,
                next_retry_at: Instant::now(),
                attempts: 0,
            },
        );
        {
            let mut guard = ForkOpGuard::arm(Arc::clone(&pending), Arc::clone(&wake), op.clone());
            guard.disarm();
        }
        let phase = pending.lock().unwrap().get(&op).unwrap().phase;
        assert_eq!(phase, OpPhase::Active);
    }

    #[test]
    fn cold_fallback_only_for_terminal_safe_outcomes() {
        assert!(ForkOutcome::AbortedReaped.allows_cold_fallback());
        assert!(ForkOutcome::NeverCreated.allows_cold_fallback());
        assert!(!ForkOutcome::Pending.allows_cold_fallback());
        assert!(!ForkOutcome::Committed.allows_cold_fallback());
        assert!(!ForkOutcome::Unknown.allows_cold_fallback());
        assert!(!ForkOutcome::LocalReapRequired.allows_cold_fallback());
        assert!(!ForkOutcome::DonorDeadUnresolved.allows_cold_fallback());
        assert!(ForkOutcome::AbortedReaped.is_remote_reap_proof());
        assert!(ForkOutcome::NeverCreated.is_remote_reap_proof());
        assert!(!ForkOutcome::LocalReapRequired.is_remote_reap_proof());
    }

    fn sample_pending(
        phase: OpPhase,
        child_pid: Option<u32>,
        local_reap_intent: bool,
        death_proof: Option<ForkOutcome>,
    ) -> PendingFork {
        PendingFork {
            operation_id: "op".into(),
            slot_key: "worker:0".into(),
            slot_generation: 1,
            sock: "/tmp/x".into(),
            fork_sent: true,
            child_pid,
            epoch: 1,
            created_at: Instant::now(),
            phase,
            death_proof,
            local_reap_intent,
            next_retry_at: Instant::now(),
            attempts: 0,
        }
    }

    #[test]
    fn dead_epoch_drops_identityless_abandoned_keeps_child_or_active() {
        assert!(!keep_dead_epoch_pending(&sample_pending(
            OpPhase::Abandoned,
            None,
            false,
            None,
        )));
        assert!(!keep_dead_epoch_pending(&sample_pending(
            OpPhase::Resolving,
            None,
            false,
            None,
        )));
        assert!(keep_dead_epoch_pending(&sample_pending(
            OpPhase::Abandoned,
            Some(42),
            false,
            None,
        )));
        assert!(keep_dead_epoch_pending(&sample_pending(
            OpPhase::Active,
            None,
            false,
            None,
        )));
        assert!(keep_dead_epoch_pending(&sample_pending(
            OpPhase::Abandoned,
            None,
            true,
            None,
        )));
        assert!(keep_dead_epoch_pending(&sample_pending(
            OpPhase::Abandoned,
            None,
            false,
            Some(ForkOutcome::NeverCreated),
        )));
    }

    #[test]
    fn php_outcome_strings_map() {
        assert_eq!(
            ForkOutcome::from_php("aborted_reaped"),
            ForkOutcome::AbortedReaped
        );
        assert_eq!(ForkOutcome::from_php("committed"), ForkOutcome::Committed);
        assert_eq!(ForkOutcome::from_php("bogus"), ForkOutcome::Unknown);
    }

    #[allow(clippy::too_many_arguments)]
    fn body(
        op: Option<&str>,
        outcome: &str,
        epoch: Option<u64>,
        ok: bool,
        acked: Option<bool>,
        reaped: Option<bool>,
        pid: Option<u32>,
        identity_pinned: Option<bool>,
    ) -> ForkControlBody {
        ForkControlBody {
            ok,
            error: None,
            outcome: Some(outcome.into()),
            reaped,
            pid,
            acked,
            operation_id: op.map(str::to_string),
            epoch,
            tombstone: false,
            identity_pinned,
        }
    }

    #[test]
    fn control_parse_fail_closed() {
        let op = "op-1";
        assert_eq!(
            parse_control_outcome(
                op,
                None,
                &body(
                    None,
                    "committed",
                    None,
                    true,
                    Some(true),
                    None,
                    Some(1),
                    None
                ),
                ControlKind::Ack
            ),
            ForkOutcome::Unknown
        );
        assert_eq!(
            parse_control_outcome(
                op,
                Some(1),
                &body(
                    Some(op),
                    "aborted_reaped",
                    Some(1),
                    true,
                    None,
                    Some(false),
                    Some(1),
                    None
                ),
                ControlKind::Abort
            ),
            ForkOutcome::Unknown
        );
        assert_eq!(
            parse_control_outcome(
                op,
                None,
                &body(
                    Some(op),
                    "committed",
                    None,
                    true,
                    Some(true),
                    Some(false),
                    Some(42),
                    None
                ),
                ControlKind::Ack
            ),
            ForkOutcome::Unknown
        );
        // wrong epoch
        assert_eq!(
            parse_control_outcome(
                op,
                Some(9),
                &body(
                    Some(op),
                    "committed",
                    Some(1),
                    true,
                    Some(true),
                    Some(false),
                    Some(42),
                    None
                ),
                ControlKind::Ack
            ),
            ForkOutcome::Unknown
        );
        assert_eq!(
            parse_control_outcome(
                op,
                Some(1),
                &body(
                    Some(op),
                    "committed",
                    Some(1),
                    true,
                    None,
                    Some(false),
                    Some(42),
                    None
                ),
                ControlKind::Ack
            ),
            ForkOutcome::Unknown
        );
        assert_eq!(
            parse_control_outcome(
                op,
                Some(1),
                &body(
                    Some(op),
                    "committed",
                    Some(1),
                    true,
                    None,
                    Some(false),
                    Some(42),
                    None
                ),
                ControlKind::Status
            ),
            ForkOutcome::Committed
        );
        assert_eq!(
            parse_control_outcome(
                op,
                Some(1),
                &body(
                    Some(op),
                    "committed",
                    Some(1),
                    true,
                    Some(true),
                    Some(false),
                    Some(42),
                    None
                ),
                ControlKind::Ack
            ),
            ForkOutcome::Committed
        );
        // NeverCreated requires reaped=true
        assert_eq!(
            parse_control_outcome(
                op,
                Some(1),
                &body(
                    Some(op),
                    "never_created",
                    Some(1),
                    true,
                    None,
                    None,
                    None,
                    None
                ),
                ControlKind::Abort
            ),
            ForkOutcome::Unknown
        );
        assert_eq!(
            parse_control_outcome(
                op,
                Some(1),
                &body(
                    Some(op),
                    "never_created",
                    Some(1),
                    true,
                    None,
                    Some(true),
                    None,
                    None
                ),
                ControlKind::Abort
            ),
            ForkOutcome::NeverCreated
        );
        // Pin requires identity_pinned=false
        assert_eq!(
            parse_control_outcome(
                op,
                Some(1),
                &body(
                    Some(op),
                    "pending",
                    Some(1),
                    true,
                    None,
                    Some(false),
                    Some(7),
                    None
                ),
                ControlKind::Pin
            ),
            ForkOutcome::Unknown
        );
        assert_eq!(
            parse_control_outcome(
                op,
                Some(1),
                &body(
                    Some(op),
                    "pending",
                    Some(1),
                    true,
                    None,
                    Some(false),
                    Some(7),
                    Some(false)
                ),
                ControlKind::Pin
            ),
            ForkOutcome::Pending
        );
    }

    #[test]
    fn forget_claim_guard_cancel_restores_queue() {
        let book = Arc::new(StdMutex::new(ForgetBook::default()));
        let dropped = Arc::new(AtomicU64::new(0));
        let entry = ForgetEntry {
            operation_id: "op-cancel".into(),
            epoch: 7,
            attempts: 2,
            next_at: Instant::now(),
        };
        {
            let mut b = book.lock().unwrap();
            b.set_active_epoch(7).unwrap();
            b.inflight
                .insert(entry.operation_id.clone(), entry.clone());
            sync_occupied(&mut b);
        }
        {
            let guard = ForgetClaimGuard::take(Arc::clone(&book), Arc::clone(&dropped), entry);
            assert_eq!(guard.operation_id(), "op-cancel");
            // Drop without complete → requeue same epoch.
        }
        let book = book.lock().unwrap();
        assert!(book.inflight.is_empty());
        assert_eq!(book.queue.len(), 1);
        assert_eq!(book.queue[0].operation_id, "op-cancel");
        assert_eq!(book.queue[0].attempts, 2);
        assert_eq!(dropped.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn forget_claim_guard_complete_does_not_requeue() {
        let book = Arc::new(StdMutex::new(ForgetBook::default()));
        let dropped = Arc::new(AtomicU64::new(0));
        let entry = ForgetEntry {
            operation_id: "op-ok".into(),
            epoch: 3,
            attempts: 0,
            next_at: Instant::now(),
        };
        {
            let mut b = book.lock().unwrap();
            b.set_active_epoch(3).unwrap();
            b.inflight
                .insert(entry.operation_id.clone(), entry.clone());
            sync_occupied(&mut b);
        }
        let guard = ForgetClaimGuard::take(Arc::clone(&book), Arc::clone(&dropped), entry);
        guard.complete();
        let book = book.lock().unwrap();
        assert!(book.queue.is_empty());
        assert!(book.inflight.is_empty());
    }

    #[test]
    fn forget_claim_guard_drops_on_epoch_retire() {
        let book = Arc::new(StdMutex::new(ForgetBook::default()));
        let dropped = Arc::new(AtomicU64::new(0));
        let entry = ForgetEntry {
            operation_id: "op-stale".into(),
            epoch: 7,
            attempts: 1,
            next_at: Instant::now(),
        };
        {
            let mut b = book.lock().unwrap();
            b.set_active_epoch(7).unwrap();
            b.inflight
                .insert(entry.operation_id.clone(), entry.clone());
            sync_occupied(&mut b);
            // Concurrent retirement under same mutex — Drop must not requeue.
            let _ = b.retire_epoch(7);
        }
        {
            let _guard = ForgetClaimGuard::take(Arc::clone(&book), Arc::clone(&dropped), entry);
        }
        let book = book.lock().unwrap();
        assert!(book.queue.is_empty());
        assert!(book.inflight.is_empty());
        assert_eq!(dropped.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn forget_retire_inflight_accounted_once_across_double_retire() {
        let book = Arc::new(StdMutex::new(ForgetBook::default()));
        let dropped = Arc::new(AtomicU64::new(0));
        let entry = ForgetEntry {
            operation_id: "op-inflight".into(),
            epoch: 9,
            attempts: 0,
            next_at: Instant::now(),
        };
        let mut retired_via_book = 0usize;
        {
            let mut b = book.lock().unwrap();
            b.set_active_epoch(9).unwrap();
            b.inflight
                .insert(entry.operation_id.clone(), entry.clone());
            sync_occupied(&mut b);
            // Inflight must not be counted by retire_epoch (guard owns the drop).
            retired_via_book += b.retire_epoch(9);
            retired_via_book += b.retire_epoch(9); // idempotent
            assert_eq!(retired_via_book, 0);
            assert!(b.inflight.contains_key("op-inflight"));
        }
        {
            let _guard = ForgetClaimGuard::take(Arc::clone(&book), Arc::clone(&dropped), entry);
        }
        let book = book.lock().unwrap();
        assert!(book.queue.is_empty());
        assert!(book.inflight.is_empty());
        assert_eq!(dropped.load(Ordering::Relaxed), 1);
        assert_eq!(retired_via_book + dropped.load(Ordering::Relaxed) as usize, 1);
    }

    #[test]
    fn forget_deferred_epoch_conflict_keeps_original() {
        let mut book = ForgetBook::default();
        book.set_active_epoch(1).unwrap();
        book.deferred.insert(
            "op".into(),
            ForgetEntry {
                operation_id: "op".into(),
                epoch: 1,
                attempts: 0,
                next_at: Instant::now(),
            },
        );
        sync_occupied(&mut book);
        book.active_epoch = Some(2);
        book.epoch_to_gen.insert(2, book.local_gen + 1);
        book.local_gen += 1;
        let before = ledger_snap(&book);
        let err = book.defer_entry(ForgetEntry {
            operation_id: "op".into(),
            epoch: 2,
            attempts: 0,
            next_at: Instant::now(),
        });
        assert!(matches!(err, Err((_, "fork_key_conflict"))));
        assert_eq!(ledger_snap(&book), before);

        // Live enqueue against other-epoch deferred also conflicts.
        book.active_epoch = Some(2);
        let err = book.try_enqueue(ForgetEntry {
            operation_id: "op".into(),
            epoch: 2,
            attempts: 0,
            next_at: Instant::now(),
        });
        assert!(matches!(err, Err((_, "fork_key_conflict"))));
        assert_eq!(ledger_snap(&book), before);
    }

    /// Full ledger content snap (epochs + attempts), not just lengths.
    #[derive(Debug, PartialEq, Eq)]
    struct LedgerSnap {
        reserved: Vec<(String, u64)>,
        deferred: Vec<(String, u64, u32)>,
        queue: Vec<(String, u64)>,
        inflight: Vec<(String, u64)>,
        depth: usize,
    }

    fn ledger_snap(book: &ForgetBook) -> LedgerSnap {
        let mut reserved: Vec<_> = book
            .reserved
            .iter()
            .map(|(k, v)| (k.clone(), *v))
            .collect();
        reserved.sort();
        let mut deferred: Vec<_> = book
            .deferred
            .iter()
            .map(|(k, e)| (k.clone(), e.epoch, e.attempts))
            .collect();
        deferred.sort();
        let queue: Vec<_> = book
            .queue
            .iter()
            .map(|e| (e.operation_id.clone(), e.epoch))
            .collect();
        let mut inflight: Vec<_> = book
            .inflight
            .iter()
            .map(|(k, e)| (k.clone(), e.epoch))
            .collect();
        inflight.sort();
        LedgerSnap {
            reserved,
            deferred,
            queue,
            inflight,
            depth: book.depth(),
        }
    }

    fn sync_occupied(book: &mut ForgetBook) {
        book.recompute_occupied();
    }

    #[test]
    fn forget_enqueue_err_leaves_ledger_intact_on_cross_state_conflict() {
        // Invariant-broken fixture: reserved(E2) + deferred(E1) for same op.
        // validate-before-mutate must not strip reservation before detecting conflict.
        let mut book = ForgetBook::default();
        book.set_active_epoch(2).unwrap();
        book.reserved.insert("op".into(), 2);
        book.deferred.insert(
            "op".into(),
            ForgetEntry {
                operation_id: "op".into(),
                epoch: 1,
                attempts: 0,
                next_at: Instant::now(),
            },
        );
        sync_occupied(&mut book);
        let before = ledger_snap(&book);
        let err = book.try_enqueue(ForgetEntry {
            operation_id: "op".into(),
            epoch: 2,
            attempts: 0,
            next_at: Instant::now(),
        });
        assert!(matches!(err, Err((_, "fork_key_conflict"))));
        assert_eq!(ledger_snap(&book), before);
        assert_eq!(book.reserved.get("op"), Some(&2));
        assert_eq!(book.deferred.get("op").map(|e| e.epoch), Some(1));
    }

    #[test]
    fn forget_same_epoch_dual_reserved_deferred_conflicts() {
        let mut book = ForgetBook::default();
        book.set_active_epoch(1).unwrap();
        book.reserved.insert("op".into(), 1);
        book.deferred.insert(
            "op".into(),
            ForgetEntry {
                operation_id: "op".into(),
                epoch: 1,
                attempts: 3,
                next_at: Instant::now(),
            },
        );
        sync_occupied(&mut book);
        let before = ledger_snap(&book);
        let err = book.try_enqueue(ForgetEntry {
            operation_id: "op".into(),
            epoch: 1,
            attempts: 0,
            next_at: Instant::now(),
        });
        assert!(matches!(err, Err((_, "fork_key_conflict"))));
        assert_eq!(ledger_snap(&book), before);
        assert_eq!(book.deferred.get("op").map(|e| e.attempts), Some(3));
        assert!(book.queue.is_empty());
    }

    #[test]
    fn forget_defer_keeps_existing_attempts_and_strips_reserved() {
        let mut book = ForgetBook::default();
        book.set_active_epoch(1).unwrap();
        book.reserved.insert("op".into(), 1);
        let next = Instant::now() + Duration::from_secs(5);
        book.deferred.insert(
            "op".into(),
            ForgetEntry {
                operation_id: "op".into(),
                epoch: 1,
                attempts: 4,
                next_at: next,
            },
        );
        sync_occupied(&mut book);
        book.defer_entry(ForgetEntry {
            operation_id: "op".into(),
            epoch: 1,
            attempts: 0,
            next_at: Instant::now(),
        })
        .unwrap();
        assert!(!book.reserved.contains_key("op"));
        let d = book.deferred.get("op").unwrap();
        assert_eq!(d.attempts, 4);
        assert_eq!(d.next_at, next);
        assert_eq!(book.depth(), 1);
    }

    #[test]
    fn forget_enqueue_normalizes_stale_tokens_when_inflight() {
        let mut book = ForgetBook::default();
        book.set_active_epoch(1).unwrap();
        book.reserved.insert("op".into(), 1);
        book.inflight.insert(
            "op".into(),
            ForgetEntry {
                operation_id: "op".into(),
                epoch: 1,
                attempts: 1,
                next_at: Instant::now(),
            },
        );
        sync_occupied(&mut book);
        assert!(matches!(
            book.try_enqueue(ForgetEntry {
                operation_id: "op".into(),
                epoch: 1,
                attempts: 0,
                next_at: Instant::now(),
            }),
            Ok(EnqueueOutcome::AlreadyPresent)
        ));
        assert!(!book.reserved.contains_key("op"));
        assert!(book.inflight.contains_key("op"));
        assert!(book.queue.is_empty());
        assert_eq!(book.depth(), 1);
    }

    #[test]
    fn forget_enqueue_err_matrix_preserves_snapshot() {
        let mut book = ForgetBook::default();
        book.set_active_epoch(1).unwrap();
        book.try_reserve("r", 1).unwrap();
        book.deferred.insert(
            "d".into(),
            ForgetEntry {
                operation_id: "d".into(),
                epoch: 1,
                attempts: 0,
                next_at: Instant::now(),
            },
        );
        book.queue.push_back(ForgetEntry {
            operation_id: "q".into(),
            epoch: 1,
            attempts: 0,
            next_at: Instant::now(),
        });
        book.inflight.insert(
            "i".into(),
            ForgetEntry {
                operation_id: "i".into(),
                epoch: 1,
                attempts: 0,
                next_at: Instant::now(),
            },
        );
        sync_occupied(&mut book);
        // Foreign-epoch attempts against each state.
        for (op, reason) in [
            ("r", "reservation_epoch_mismatch"),
            ("d", "fork_key_conflict"),
            ("q", "fork_key_conflict"),
            ("i", "fork_key_conflict"),
        ] {
            book.active_epoch = Some(2);
            book.epoch_to_gen.entry(2).or_insert(book.local_gen + 1);
            let before = ledger_snap(&book);
            let depth_before = book.depth();
            let err = book.try_enqueue(ForgetEntry {
                operation_id: op.into(),
                epoch: 2,
                attempts: 0,
                next_at: Instant::now(),
            });
            assert!(
                matches!(err, Err((_, r)) if r == reason),
                "op={op} got {err:?}"
            );
            assert_eq!(ledger_snap(&book), before);
            assert_eq!(book.depth(), depth_before);
            book.active_epoch = Some(1);
        }
        // CAP boundary: full reserved, foreign deferred without token must fail intact.
        let mut full = ForgetBook::default();
        full.set_active_epoch(1).unwrap();
        for i in 0..ForgetBook::CAP {
            full.try_reserve(&format!("full-{i}"), 1).unwrap();
        }
        let before = ledger_snap(&full);
        let err = full.defer_entry(ForgetEntry {
            operation_id: "orphan".into(),
            epoch: 1,
            attempts: 0,
            next_at: Instant::now(),
        });
        assert!(matches!(err, Err((_, "capacity"))));
        assert_eq!(ledger_snap(&full), before);
    }

    #[test]
    fn forget_release_reservation_is_epoch_aware() {
        let mut book = ForgetBook::default();
        book.set_active_epoch(2).unwrap();
        book.try_reserve("op", 2).unwrap();
        assert!(!book.release_reservation("op", 1)); // stale epoch — no-op
        assert_eq!(book.reserved.get("op"), Some(&2));
        assert!(book.release_reservation("op", 2));
        assert!(!book.reserved.contains_key("op"));
        assert_eq!(book.depth(), 0);
    }

    #[test]
    fn forget_try_reserve_rejects_foreign_epoch_in_other_index() {
        let mut book = ForgetBook::default();
        book.set_active_epoch(1).unwrap();
        book.deferred.insert(
            "op".into(),
            ForgetEntry {
                operation_id: "op".into(),
                epoch: 1,
                attempts: 0,
                next_at: Instant::now(),
            },
        );
        sync_occupied(&mut book);
        book.set_active_epoch(1).unwrap();
        // Force live epoch 2 while deferred still owns op@1.
        book.active_epoch = Some(2);
        book.epoch_to_gen.insert(2, book.local_gen + 1);
        book.local_gen += 1;
        // epoch_live(2) needs gen >= retired — set via set_active after clearing active.
        book.active_epoch = None;
        book.set_active_epoch(2).unwrap();
        assert_eq!(book.try_reserve("op", 2), Err("fork_key_conflict"));
        assert_eq!(book.deferred.get("op").map(|e| e.epoch), Some(1));
        assert!(!book.reserved.contains_key("op"));
        assert_eq!(book.depth(), 1);
    }

    #[test]
    fn forget_occupied_tracks_depth_without_double_count_on_convert() {
        let mut book = ForgetBook::default();
        book.set_active_epoch(1).unwrap();
        book.try_reserve("a", 1).unwrap();
        assert_eq!(book.depth(), 1);
        assert!(matches!(
            book.try_enqueue(ForgetEntry {
                operation_id: "a".into(),
                epoch: 1,
                attempts: 0,
                next_at: Instant::now(),
            }),
            Ok(EnqueueOutcome::Queued)
        ));
        assert_eq!(book.depth(), 1);
        assert!(book.reserved.is_empty());
        assert_eq!(book.queue.len(), 1);
        let ClaimDue { claim, .. } = book.claim_due(Instant::now());
        assert!(claim.is_some());
        assert_eq!(book.depth(), 1);
        assert!(book.inflight.contains_key("a"));
        assert_eq!(book.depth(), book.oracle_depth());
    }

    #[test]
    fn forget_retired_replay_does_not_drift_occupied_under_cap() {
        // P0 regression: ProvenRetired on a missing op must not decrement CAP.
        let mut book = ForgetBook::default();
        book.set_active_epoch(1).unwrap();
        let _ = book.retire_epoch(1);
        book.set_active_epoch(2).unwrap();
        for i in 0..ForgetBook::CAP {
            book.try_reserve(&format!("live-{i}"), 2).unwrap();
        }
        assert_eq!(book.depth(), ForgetBook::CAP);
        assert_eq!(book.oracle_depth(), ForgetBook::CAP);
        // Stale replay for retired epoch, op never in ledger.
        assert!(matches!(
            book.try_enqueue(ForgetEntry {
                operation_id: "ghost".into(),
                epoch: 1,
                attempts: 0,
                next_at: Instant::now(),
            }),
            Ok(EnqueueOutcome::ProvenRetired)
        ));
        assert_eq!(book.depth(), ForgetBook::CAP);
        assert_eq!(book.oracle_depth(), ForgetBook::CAP);
        // Must still refuse overflow — drifted CAP would wrongly accept.
        assert_eq!(book.try_reserve("overflow", 2), Err("capacity"));
        // Second replay still no drift.
        assert!(matches!(
            book.try_enqueue(ForgetEntry {
                operation_id: "ghost".into(),
                epoch: 1,
                attempts: 0,
                next_at: Instant::now(),
            }),
            Ok(EnqueueOutcome::ProvenRetired)
        ));
        assert_eq!(book.depth(), ForgetBook::CAP);
        assert_eq!(book.oracle_depth(), ForgetBook::CAP);
        assert_eq!(book.try_reserve("overflow-2", 2), Err("capacity"));
    }

    #[test]
    fn forget_defer_normalizes_reserved_when_inflight() {
        let mut book = ForgetBook::default();
        book.set_active_epoch(1).unwrap();
        book.reserved.insert("op".into(), 1);
        book.inflight.insert(
            "op".into(),
            ForgetEntry {
                operation_id: "op".into(),
                epoch: 1,
                attempts: 1,
                next_at: Instant::now(),
            },
        );
        sync_occupied(&mut book);
        book.defer_entry(ForgetEntry {
            operation_id: "op".into(),
            epoch: 1,
            attempts: 0,
            next_at: Instant::now(),
        })
        .unwrap();
        assert!(!book.reserved.contains_key("op"));
        assert!(book.inflight.contains_key("op"));
        assert!(!book.deferred.contains_key("op"));
        assert_eq!(book.depth(), book.oracle_depth());
        assert_eq!(book.depth(), 1);
    }

    #[test]
    fn forget_retired_entry_does_not_wipe_live_reservation() {
        let mut book = ForgetBook::default();
        book.set_active_epoch(1).unwrap();
        let _ = book.retire_epoch(1);
        book.set_active_epoch(2).unwrap();
        book.try_reserve("op", 2).unwrap();
        // Attempt to enqueue a proven-retired epoch must not clear live reservation.
        assert!(matches!(
            book.try_enqueue(ForgetEntry {
                operation_id: "op".into(),
                epoch: 1,
                attempts: 0,
                next_at: Instant::now(),
            }),
            Ok(EnqueueOutcome::ProvenRetired)
        ));
        assert_eq!(book.reserved.get("op"), Some(&2));
        assert_eq!(book.depth(), 1);
    }

    #[test]
    fn forget_claim_due_reports_drops_with_claim() {
        let mut book = ForgetBook::default();
        book.set_active_epoch(1).unwrap();
        book.queue.push_back(ForgetEntry {
            operation_id: "stale".into(),
            epoch: 1,
            attempts: 0,
            next_at: Instant::now(),
        });
        sync_occupied(&mut book);
        let _ = book.retire_epoch(1);
        book.set_active_epoch(2).unwrap();
        book.queue.push_back(ForgetEntry {
            operation_id: "live".into(),
            epoch: 2,
            attempts: 0,
            next_at: Instant::now(),
        });
        // Re-insert stale row to simulate pre-retire queue residue under watermark.
        book.queue.push_front(ForgetEntry {
            operation_id: "stale2".into(),
            epoch: 1,
            attempts: 0,
            next_at: Instant::now(),
        });
        sync_occupied(&mut book);
        let ClaimDue { claim, dropped } = book.claim_due(Instant::now());
        assert_eq!(dropped, 1);
        assert_eq!(claim.as_ref().map(|e| e.operation_id.as_str()), Some("live"));
        assert!(book.queue.is_empty());
        assert!(book.inflight.contains_key("live"));
        // Watermark never revives epoch 1.
        assert_eq!(book.set_active_epoch(1), Err("epoch_previously_retired"));
    }

    #[test]
    fn forget_claim_due_keeps_other_epoch_without_retire() {
        let mut book = ForgetBook::default();
        book.set_active_epoch(2).unwrap();
        book.queue.push_back(ForgetEntry {
            operation_id: "other".into(),
            epoch: 1,
            attempts: 0,
            next_at: Instant::now(),
        });
        book.queue.push_back(ForgetEntry {
            operation_id: "live".into(),
            epoch: 2,
            attempts: 0,
            next_at: Instant::now(),
        });
        sync_occupied(&mut book);
        let ClaimDue { claim, dropped } = book.claim_due(Instant::now());
        assert_eq!(dropped, 0);
        assert_eq!(claim.as_ref().map(|e| e.operation_id.as_str()), Some("live"));
        assert_eq!(book.queue.len(), 1);
        assert_eq!(book.queue[0].operation_id, "other");
    }

    #[test]
    fn forget_claim_due_preserves_queue_without_active_epoch() {
        let mut book = ForgetBook::default();
        // active_epoch None — no claim, no drops.
        book.queue.push_back(ForgetEntry {
            operation_id: "keep".into(),
            epoch: 1,
            attempts: 0,
            next_at: Instant::now(),
        });
        sync_occupied(&mut book);
        let ClaimDue { claim, dropped } = book.claim_due(Instant::now());
        assert!(claim.is_none());
        assert_eq!(dropped, 0);
        assert_eq!(book.queue.len(), 1);
    }

    #[test]
    fn forget_reserve_blocks_second_at_cap() {
        let mut book = ForgetBook::default();
        book.set_active_epoch(1).unwrap();
        for i in 0..(ForgetBook::CAP - 1) {
            book.try_reserve(&format!("r-{i}"), 1).unwrap();
        }
        book.try_reserve("last", 1).unwrap();
        assert_eq!(book.try_reserve("overflow", 1), Err("capacity"));
        assert_eq!(book.depth(), ForgetBook::CAP);
        // Convert reservation → enqueue without consuming extra capacity.
        book.try_enqueue(ForgetEntry {
            operation_id: "last".into(),
            epoch: 1,
            attempts: 0,
            next_at: Instant::now(),
        })
        .unwrap();
        assert!(!book.reserved.contains_key("last"));
        assert_eq!(book.depth(), ForgetBook::CAP);
    }

    #[test]
    fn local_reap_required_is_not_cold_but_is_local_apply() {
        assert!(!ForkOutcome::LocalReapRequired.allows_cold_fallback());
        assert!(ForkOutcome::LocalReapRequired.requires_local_reap());
        assert!(!ForkOutcome::LocalReapRequired.is_remote_reap_proof());
        // Pool gate (pool.rs): cold OR local-reap reaches begin/finish cleanup.
        // Quarantine-only path is only for !cold && !local_reap.
        let reaches_local_apply = |o: ForkOutcome| o.allows_cold_fallback() || o.requires_local_reap();
        assert!(reaches_local_apply(ForkOutcome::LocalReapRequired));
        assert!(reaches_local_apply(ForkOutcome::AbortedReaped));
        assert!(!reaches_local_apply(ForkOutcome::Unknown));
        assert!(!reaches_local_apply(ForkOutcome::DonorDeadUnresolved));
        // allows_pending_retire only after Applied/AlreadyApplied — not on outcome alone.
        assert!(!ApplyResult::Retry.allows_pending_retire());
        assert!(ApplyResult::Applied.allows_pending_retire());
    }

    #[test]
    fn forget_book_never_revives_retired_wire_epoch() {
        let mut book = ForgetBook::default();
        for i in 1..=70u64 {
            book.set_active_epoch(i).unwrap();
            let _ = book.retire_epoch(i);
        }
        // Local-gen watermark — epoch 1 stays retired forever (no 64-slot eviction).
        assert_eq!(book.set_active_epoch(1), Err("epoch_previously_retired"));
        assert_eq!(book.set_active_epoch(70), Err("epoch_previously_retired"));
        book.set_active_epoch(71).unwrap();
        assert!(book.epoch_live(71));
    }

    #[test]
    fn forget_enqueue_defers_on_mismatch_then_promotes() {
        let mut book = ForgetBook::default();
        book.set_active_epoch(1).unwrap();
        book.try_reserve("op", 1).unwrap();
        // Simulate partial publication: active moved without proven retire of reservation epoch.
        book.active_epoch = Some(2);
        book.epoch_to_gen.insert(2, book.local_gen + 1);
        book.local_gen += 1;
        assert!(matches!(
            book.try_enqueue(ForgetEntry {
                operation_id: "op".into(),
                epoch: 1,
                attempts: 0,
                next_at: Instant::now(),
            }),
            Ok(EnqueueOutcome::Deferred)
        ));
        // Reserved→Deferred conversion: same CAP unit, never both.
        assert!(!book.reserved.contains_key("op"));
        assert!(book.deferred.contains_key("op"));
        assert_eq!(book.depth(), 1);
        // Restore live epoch 1 without retiring — promote deferred into queue.
        book.active_epoch = Some(1);
        book.promote_deferred();
        assert!(!book.deferred.contains_key("op"));
        assert!(!book.reserved.contains_key("op"));
        assert_eq!(book.queue.len(), 1);
        assert_eq!(book.queue[0].operation_id, "op");
        assert_eq!(book.depth(), 1);
    }

    #[test]
    fn forget_defer_preserves_capacity_conservation() {
        let mut book = ForgetBook::default();
        book.set_active_epoch(1).unwrap();
        for i in 0..ForgetBook::CAP {
            book.try_reserve(&format!("r-{i}"), 1).unwrap();
        }
        assert_eq!(book.depth(), ForgetBook::CAP);
        // Defer one reserved op → depth stays CAP (token convert, not add).
        book.active_epoch = Some(2);
        book.epoch_to_gen.insert(2, book.local_gen + 1);
        book.local_gen += 1;
        let _ = book.try_enqueue(ForgetEntry {
            operation_id: "r-0".into(),
            epoch: 1,
            attempts: 0,
            next_at: Instant::now(),
        });
        assert_eq!(book.depth(), ForgetBook::CAP);
        assert!(book.deferred.contains_key("r-0"));
        assert!(!book.reserved.contains_key("r-0"));
        // Defer all remaining reservations.
        for i in 1..ForgetBook::CAP {
            let _ = book.try_enqueue(ForgetEntry {
                operation_id: format!("r-{i}"),
                epoch: 1,
                attempts: 0,
                next_at: Instant::now(),
            });
        }
        assert_eq!(book.depth(), ForgetBook::CAP);
        assert_eq!(book.deferred.len(), ForgetBook::CAP);
        assert!(book.reserved.is_empty());
        // New deferred without reservation at full CAP must fail.
        let err = book.defer_entry(ForgetEntry {
            operation_id: "orphan".into(),
            epoch: 1,
            attempts: 0,
            next_at: Instant::now(),
        });
        assert!(matches!(err, Err((_, "capacity"))));
        assert_eq!(book.depth(), ForgetBook::CAP);
        // Retire counts unique ops once (not reserved+deferred double).
        book.active_epoch = Some(1);
        let cleared = book.retire_epoch(1);
        assert_eq!(cleared, ForgetBook::CAP);
        assert_eq!(book.depth(), 0);
    }

    #[test]
    fn forget_reservation_epoch_mismatch_does_not_rewrite() {
        let mut book = ForgetBook::default();
        book.set_active_epoch(1).unwrap();
        book.try_reserve("op", 1).unwrap();
        book.set_active_epoch(1).unwrap(); // idempotent
        // Force a live epoch that matches the *new* entry while reservation stays on 1.
        book.active_epoch = Some(2);
        book.epoch_to_gen.insert(2, book.local_gen + 1);
        book.local_gen += 1;
        book.active_epoch = Some(2);
        let err = book.try_enqueue(ForgetEntry {
            operation_id: "op".into(),
            epoch: 2,
            attempts: 0,
            next_at: Instant::now(),
        });
        assert!(matches!(err, Err((_, "reservation_epoch_mismatch"))));
        assert_eq!(book.reserved.get("op"), Some(&1));
        assert!(!book.deferred.contains_key("op"));
        assert_eq!(book.depth(), 1);
    }

    #[test]
    fn forget_book_capacity_is_atomic() {
        let mut book = ForgetBook::default();
        book.set_active_epoch(1).unwrap();
        for i in 0..ForgetBook::CAP {
            assert!(book
                .try_enqueue(ForgetEntry {
                    operation_id: format!("op-{i}"),
                    epoch: 1,
                    attempts: 0,
                    next_at: Instant::now(),
                })
                .is_ok());
        }
        let err = book.try_enqueue(ForgetEntry {
            operation_id: "overflow".into(),
            epoch: 1,
            attempts: 0,
            next_at: Instant::now(),
        });
        assert!(err.is_err());
        assert_eq!(book.depth(), ForgetBook::CAP);
        assert_eq!(book.high_water, ForgetBook::CAP);
    }

    #[tokio::test]
    async fn shutdown_publish_survives_cancel_while_awaiting_lock() {
        let life = Arc::new(Mutex::new(Lifecycle {
            phase: LifecyclePhase::Stopping,
            generation: 1,
            shutdown_done: Some(Arc::new(Notify::new())),
            shutdown_result: None,
        }));
        // Hold lock so owner publish blocks, then cancel owner before it writes.
        let held = life.lock().await;
        let life_owner = Arc::clone(&life);
        let owner = tokio::spawn(async move {
            let mut life = life_owner.lock().await;
            let published = DonorHandle::apply_shutdown_result(
                &mut life,
                ShutdownResult {
                    dirty: false,
                    pending_ops: 0,
                    forget_pending: 0,
                },
            );
            assert!(published);
        });
        // Give owner time to park on the mutex, then abort (JoinError path).
        tokio::task::yield_now().await;
        owner.abort();
        let join_err = owner.await.expect_err("owner must be cancelled");
        assert!(join_err.is_cancelled());
        drop(held);
        // Supervisor publishes dirty exactly once after lock is free.
        {
            let mut life = life.lock().await;
            assert!(life.shutdown_result.is_none());
            assert!(DonorHandle::apply_shutdown_result(
                &mut life,
                ShutdownResult {
                    dirty: true,
                    pending_ops: usize::MAX,
                    forget_pending: usize::MAX,
                },
            ));
            assert_eq!(life.phase, LifecyclePhase::Stopped);
            assert!(life.shutdown_result.as_ref().is_some_and(|r| r.dirty));
            // Second publisher is a no-op.
            assert!(!DonorHandle::apply_shutdown_result(
                &mut life,
                ShutdownResult {
                    dirty: false,
                    pending_ops: 0,
                    forget_pending: 0,
                },
            ));
            assert!(life.shutdown_result.as_ref().is_some_and(|r| r.dirty));
        }
    }
}
