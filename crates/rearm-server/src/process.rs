//! Process identity for force-kill without holding the worker IPC mutex.
//!
//! On Linux, registration **requires** `pidfd_open` (fail closed). Signal via
//! `pidfd_send_signal` — no bare-PID kill fallback in production. Slot
//! generation tokens make cleanup/register collision-safe.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use tracing::warn;

#[cfg(target_os = "linux")]
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};

/// Shared gate: once draining, no new PHP process may be spawned.
#[derive(Debug, Default)]
pub struct SpawnGate {
    draining: AtomicBool,
}

impl SpawnGate {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            draining: AtomicBool::new(false),
        })
    }

    pub fn begin_drain(&self) {
        self.draining.store(true, Ordering::SeqCst);
    }

    pub fn may_spawn(&self) -> bool {
        !self.draining.load(Ordering::Acquire)
    }

    pub fn is_draining(&self) -> bool {
        self.draining.load(Ordering::Acquire)
    }
}

/// Outcome of a force-kill attempt (signal ≠ reap).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KillOutcome {
    Empty,
    Sent {
        generation: u64,
        pid: u32,
    },
    Gone {
        generation: u64,
        pid: u32,
    },
    /// Entry kept for retry (permission / identity / generation mismatch).
    Kept {
        generation: u64,
        pid: u32,
        reason: String,
    },
}

/// Supervised OS process identity.
#[derive(Debug)]
pub struct ProcessHandle {
    pid: u32,
    generation: u64,
    /// `/proc/<pid>/stat` starttime (after `)`: index 19) — diagnostic / non-Linux.
    #[allow(dead_code)]
    starttime: Option<u64>,
    #[cfg(target_os = "linux")]
    pidfd: OwnedFd,
}

impl ProcessHandle {
    /// Open identity for `pid`. Linux requires a live pidfd (fail closed).
    pub fn try_open(pid: u32, generation: u64) -> Result<Self, String> {
        if pid == 0 || pid > i32::MAX as u32 {
            return Err(format!("refusing invalid pid {pid}"));
        }

        let starttime = read_starttime(pid);

        #[cfg(target_os = "linux")]
        {
            let pidfd = open_pidfd(pid)?;
            Ok(Self {
                pid,
                generation,
                starttime,
                pidfd,
            })
        }
        #[cfg(not(target_os = "linux"))]
        {
            let starttime = starttime.ok_or_else(|| {
                format!("pid {pid}: no process identity available on this platform; fail closed")
            })?;
            Ok(Self {
                pid,
                generation,
                starttime: Some(starttime),
            })
        }
    }

    pub fn pid(&self) -> u32 {
        self.pid
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// Liveness via pidfd (Linux) or starttime match (fallback platforms).
    pub fn is_alive(&self) -> bool {
        #[cfg(target_os = "linux")]
        {
            pidfd_signal0(&self.pidfd).is_ok()
        }
        #[cfg(not(target_os = "linux"))]
        {
            match self.starttime {
                Some(expected) => read_starttime(self.pid) == Some(expected),
                None => false,
            }
        }
    }

    /// SIGKILL via pidfd only on Linux; starttime-checked kill elsewhere.
    pub fn kill_if_same(&self) -> Result<bool, String> {
        #[cfg(target_os = "linux")]
        {
            pidfd_kill(&self.pidfd, libc::SIGKILL)
                .map_err(|e| format!("pidfd_send_signal({}, SIGKILL) failed: {e}", self.pid))
        }
        #[cfg(not(target_os = "linux"))]
        {
            match self.starttime {
                Some(expected) => {
                    if read_starttime(self.pid) != Some(expected) {
                        return Err(format!(
                            "pid {} identity mismatch (possible reuse); refusing kill",
                            self.pid
                        ));
                    }
                }
                None => {
                    return Err(format!(
                        "pid {}: no durable identity for kill; refuse",
                        self.pid
                    ));
                }
            }
            #[cfg(unix)]
            {
                let rc = unsafe { libc::kill(self.pid as i32, libc::SIGKILL) };
                if rc == 0 {
                    return Ok(true);
                }
                let err = std::io::Error::last_os_error();
                if err.raw_os_error() == Some(libc::ESRCH) {
                    return Ok(false);
                }
                Err(format!("kill({}, SIGKILL) failed: {err}", self.pid))
            }
            #[cfg(not(unix))]
            {
                Err(format!(
                    "pid {}: kill unsupported on this platform",
                    self.pid
                ))
            }
        }
    }
}

/// Per-slot process registry living outside the worker IPC mutex.
#[derive(Debug)]
pub struct ProcessRegistry {
    slots: Vec<Mutex<Option<ProcessHandle>>>,
    generations: AtomicU64,
}

impl ProcessRegistry {
    pub fn new(n: usize) -> Self {
        Self {
            slots: (0..n).map(|_| Mutex::new(None)).collect(),
            generations: AtomicU64::new(1),
        }
    }

    fn lock(&self, id: usize) -> Option<MutexGuard<'_, Option<ProcessHandle>>> {
        self.slots
            .get(id)
            .map(|m| m.lock().unwrap_or_else(|e| e.into_inner()))
    }

    /// Register before connect retry. Refuses overwrite of an occupied slot.
    pub fn register(&self, id: usize, pid: u32) -> Result<u64, String> {
        let generation = self.generations.fetch_add(1, Ordering::Relaxed);
        let handle = ProcessHandle::try_open(pid, generation)?;
        let mut slot = self
            .lock(id)
            .ok_or_else(|| "invalid worker id".to_string())?;
        if let Some(existing) = slot.as_ref() {
            return Err(format!(
                "slot {id} already registered gen={} pid={}; refuse overwrite",
                existing.generation(),
                existing.pid()
            ));
        }
        *slot = Some(handle);
        Ok(generation)
    }

    /// Clear only if the slot still holds `generation`.
    #[allow(dead_code)]
    pub fn clear_if_generation(&self, id: usize, generation: u64) {
        if let Some(mut slot) = self.lock(id) {
            if slot.as_ref().is_some_and(|h| h.generation() == generation) {
                *slot = None;
            }
        }
    }

    pub fn get_pid(&self, id: usize) -> Option<u32> {
        self.lock(id)?.as_ref().map(|h| h.pid())
    }

    #[allow(dead_code)]
    pub fn get_generation(&self, id: usize) -> Option<u64> {
        self.lock(id)?.as_ref().map(|h| h.generation())
    }

    pub fn is_alive(&self, id: usize, generation: u64) -> bool {
        let Some(slot) = self.lock(id) else {
            return false;
        };
        match slot.as_ref() {
            Some(h) if h.generation() == generation => h.is_alive(),
            _ => false,
        }
    }

    /// Kill by slot + generation. Mismatch → Kept (no signal). Failure keeps entry.
    pub fn force_kill(&self, id: usize, generation: Option<u64>) -> KillOutcome {
        let mut slot = match self.lock(id) {
            Some(s) => s,
            None => return KillOutcome::Empty,
        };
        let Some(handle) = slot.as_ref() else {
            return KillOutcome::Empty;
        };
        let gen = handle.generation();
        let pid = handle.pid();
        if let Some(expected) = generation {
            if expected != gen {
                return KillOutcome::Kept {
                    generation: gen,
                    pid,
                    reason: format!("generation mismatch: have {gen}, want {expected}"),
                };
            }
        }
        match handle.kill_if_same() {
            Ok(true) => {
                warn!(
                    worker = id,
                    pid,
                    generation = gen,
                    "force-killed managed worker"
                );
                *slot = None;
                KillOutcome::Sent {
                    generation: gen,
                    pid,
                }
            }
            Ok(false) => {
                *slot = None;
                KillOutcome::Gone {
                    generation: gen,
                    pid,
                }
            }
            Err(reason) => {
                warn!(
                    worker = id,
                    pid,
                    generation = gen,
                    %reason,
                    "force-kill refused or failed; keeping registry entry"
                );
                KillOutcome::Kept {
                    generation: gen,
                    pid,
                    reason,
                }
            }
        }
    }
}

/// Parse starttime from a `/proc/<pid>/stat` line (or synthetic test input).
/// After the final `)`, field 0 is `state` and field 19 is `starttime`.
pub fn parse_starttime_from_stat(stat: &str) -> Option<u64> {
    let after = stat.rsplit(')').next()?;
    let fields: Vec<&str> = after.split_whitespace().collect();
    fields.get(19)?.parse().ok()
}

fn read_starttime(pid: u32) -> Option<u64> {
    #[cfg(unix)]
    {
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
        parse_starttime_from_stat(&stat)
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
        None
    }
}

#[cfg(target_os = "linux")]
fn open_pidfd(pid: u32) -> Result<OwnedFd, String> {
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid as libc::pid_t, 0i32) };
    if fd < 0 {
        let err = std::io::Error::last_os_error();
        return Err(format!("pidfd_open({pid}) failed: {err}"));
    }
    Ok(unsafe { OwnedFd::from_raw_fd(fd as RawFd) })
}

#[cfg(target_os = "linux")]
fn pidfd_kill(fd: &OwnedFd, sig: libc::c_int) -> Result<bool, std::io::Error> {
    let rc = unsafe {
        libc::syscall(
            libc::SYS_pidfd_send_signal,
            fd.as_raw_fd(),
            sig,
            std::ptr::null::<libc::c_void>(),
            0i32,
        )
    };
    if rc == 0 {
        return Ok(true);
    }
    let err = std::io::Error::last_os_error();
    if err.raw_os_error() == Some(libc::ESRCH) {
        return Ok(false);
    }
    Err(err)
}

#[cfg(target_os = "linux")]
fn pidfd_signal0(fd: &OwnedFd) -> Result<(), std::io::Error> {
    let rc = unsafe {
        libc::syscall(
            libc::SYS_pidfd_send_signal,
            fd.as_raw_fd(),
            0,
            std::ptr::null::<libc::c_void>(),
            0i32,
        )
    };
    if rc == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_starttime_with_spaces_and_parens_in_comm() {
        let mut fields = vec!["R", "1", "1", "1", "1", "0", "0", "0", "0", "0"];
        fields.extend(["0", "0", "0", "0", "0", "0", "0", "0", "0", "12345"]);
        fields.push("999");
        let after = fields.join(" ");
        let stat = format!("1 (my proc ) name) {after}");
        assert_eq!(parse_starttime_from_stat(&stat), Some(12345));
    }

    #[test]
    fn registry_register_clear_generation() {
        let reg = ProcessRegistry::new(2);
        let pid = std::process::id();
        let gen = reg
            .register(0, pid)
            .expect("Linux CI must support pidfd_open on self");
        assert_eq!(reg.get_pid(0), Some(pid));
        assert_eq!(reg.get_generation(0), Some(gen));
        reg.clear_if_generation(0, gen.wrapping_add(1));
        assert_eq!(reg.get_pid(0), Some(pid));
        reg.clear_if_generation(0, gen);
        assert_eq!(reg.get_pid(0), None);
    }

    #[test]
    fn register_refuses_overwrite() {
        let reg = ProcessRegistry::new(1);
        let pid = std::process::id();
        let _ = reg
            .register(0, pid)
            .expect("Linux CI must support pidfd_open on self");
        let err = reg.register(0, pid).unwrap_err();
        assert!(err.contains("refuse overwrite"), "{err}");
    }

    #[test]
    fn force_kill_generation_mismatch_keeps_entry() {
        let reg = ProcessRegistry::new(1);
        let pid = std::process::id();
        let gen = reg
            .register(0, pid)
            .expect("Linux CI must support pidfd_open on self");
        match reg.force_kill(0, Some(gen.wrapping_add(99))) {
            KillOutcome::Kept { .. } => {}
            other => panic!("expected Kept, got {other:?}"),
        }
        assert_eq!(reg.get_generation(0), Some(gen));
        // Cleanup without signalling self: clear by generation.
        reg.clear_if_generation(0, gen);
    }

    #[test]
    fn force_kill_missing_is_empty() {
        let reg = ProcessRegistry::new(1);
        assert_eq!(reg.force_kill(0, None), KillOutcome::Empty);
    }

    #[test]
    fn refuse_pid_zero() {
        let err = ProcessHandle::try_open(0, 1).unwrap_err();
        assert!(err.contains("invalid pid"), "{err}");
    }

    #[test]
    fn spawn_gate_blocks_after_drain() {
        let gate = SpawnGate::new();
        assert!(gate.may_spawn());
        gate.begin_drain();
        assert!(!gate.may_spawn());
        assert!(gate.is_draining());
    }
}
