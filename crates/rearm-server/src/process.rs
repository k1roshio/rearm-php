//! Process identity for force-kill without holding the worker IPC mutex.
//!
//! Bare PIDs are not enough (reuse). On Linux we prefer `pidfd_open` +
//! `pidfd_send_signal` (TOCTOU-free). As a secondary check we store
//! `/proc/<pid>/stat` starttime (field index 19 after the final `)`).
//! Registration fails closed when neither durable identity is available.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard};
use tracing::warn;

#[cfg(target_os = "linux")]
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};

/// Supervised OS process identity.
#[derive(Debug)]
pub struct ProcessHandle {
    pid: u32,
    /// Slot incarnation; stale cleanups must not clear a newer registration.
    generation: u64,
    /// `/proc/<pid>/stat` starttime (after `)`: index 19).
    starttime: Option<u64>,
    #[cfg(target_os = "linux")]
    pidfd: Option<OwnedFd>,
}

impl ProcessHandle {
    /// Open identity for `pid`. Fails closed without pidfd and starttime.
    pub fn try_open(pid: u32, generation: u64) -> Result<Self, String> {
        if pid == 0 || pid > i32::MAX as u32 {
            return Err(format!("refusing invalid pid {pid}"));
        }

        #[cfg(target_os = "linux")]
        let pidfd = open_pidfd(pid);

        let starttime = read_starttime(pid);

        #[cfg(target_os = "linux")]
        {
            if pidfd.is_none() && starttime.is_none() {
                return Err(format!(
                    "pid {pid}: no pidfd and no /proc starttime; fail closed"
                ));
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            if starttime.is_none() {
                return Err(format!(
                    "pid {pid}: no process identity available on this platform; fail closed"
                ));
            }
        }

        Ok(Self {
            pid,
            generation,
            starttime,
            #[cfg(target_os = "linux")]
            pidfd,
        })
    }

    pub fn pid(&self) -> u32 {
        self.pid
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// Send SIGKILL via pidfd when held; otherwise starttime-checked kill.
    ///
    /// `Ok(true)` = signal sent; `Ok(false)` = already gone; `Err` = keep entry.
    pub fn kill_if_same(&self) -> Result<bool, String> {
        #[cfg(target_os = "linux")]
        if let Some(fd) = self.pidfd.as_ref() {
            return pidfd_kill(fd, libc::SIGKILL)
                .map_err(|e| format!("pidfd_send_signal({}, SIGKILL) failed: {e}", self.pid));
        }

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

    /// Register immediately after spawn/fork (before connect retry).
    pub fn register(&self, id: usize, pid: u32) -> Result<u64, String> {
        let generation = self.generations.fetch_add(1, Ordering::Relaxed);
        let handle = ProcessHandle::try_open(pid, generation)?;
        let mut slot = self
            .lock(id)
            .ok_or_else(|| "invalid worker id".to_string())?;
        *slot = Some(handle);
        Ok(generation)
    }

    pub fn clear(&self, id: usize) {
        if let Some(mut slot) = self.lock(id) {
            *slot = None;
        }
    }

    /// Clear only if the slot still holds `generation` (stale cleanup safe).
    #[allow(dead_code)]
    pub fn clear_if_generation(&self, id: usize, generation: u64) {
        if let Some(mut slot) = self.lock(id) {
            if slot.as_ref().is_some_and(|h| h.generation() == generation) {
                *slot = None;
            }
        }
    }

    #[allow(dead_code)]
    pub fn get_pid(&self, id: usize) -> Option<u32> {
        self.lock(id)?.as_ref().map(|h| h.pid())
    }

    #[allow(dead_code)]
    pub fn get_generation(&self, id: usize) -> Option<u64> {
        self.lock(id)?.as_ref().map(|h| h.generation())
    }

    /// Kill the registered process. On signal/permission failure the entry is
    /// kept so a later cleanup can retry. Already-gone clears the slot.
    pub fn force_kill(&self, id: usize) -> Result<(), String> {
        let mut slot = self
            .lock(id)
            .ok_or_else(|| "invalid worker id".to_string())?;
        let Some(handle) = slot.as_ref() else {
            return Ok(());
        };
        match handle.kill_if_same() {
            Ok(true) => {
                warn!(
                    worker = id,
                    pid = handle.pid(),
                    generation = handle.generation(),
                    "force-killed managed worker"
                );
                *slot = None;
                Ok(())
            }
            Ok(false) => {
                *slot = None;
                Ok(())
            }
            Err(err) => {
                warn!(
                    worker = id,
                    pid = handle.pid(),
                    generation = handle.generation(),
                    %err,
                    "force-kill refused or failed; keeping registry entry"
                );
                Err(err)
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
fn open_pidfd(pid: u32) -> Option<OwnedFd> {
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid as libc::pid_t, 0i32) };
    if fd < 0 {
        return None;
    }
    Some(unsafe { OwnedFd::from_raw_fd(fd as RawFd) })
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_starttime_with_spaces_and_parens_in_comm() {
        // After final ')': indices 0=state ... 19=starttime; 20=vsize must be ignored.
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
        let Ok(gen) = reg.register(0, pid) else {
            return;
        };
        assert_eq!(reg.get_pid(0), Some(pid));
        assert_eq!(reg.get_generation(0), Some(gen));
        reg.clear_if_generation(0, gen.wrapping_add(1));
        assert_eq!(reg.get_pid(0), Some(pid));
        reg.clear_if_generation(0, gen);
        assert_eq!(reg.get_pid(0), None);
    }

    #[test]
    fn force_kill_missing_is_ok() {
        let reg = ProcessRegistry::new(1);
        assert!(reg.force_kill(0).is_ok());
    }

    #[test]
    fn refuse_pid_zero() {
        let err = ProcessHandle::try_open(0, 1).unwrap_err();
        assert!(err.contains("invalid pid"), "{err}");
    }

    #[test]
    fn kill_refuses_stale_starttime_without_pidfd() {
        let pid = std::process::id();
        let handle = ProcessHandle {
            pid,
            generation: 1,
            starttime: Some(0),
            #[cfg(target_os = "linux")]
            pidfd: None,
        };
        let err = handle.kill_if_same().unwrap_err();
        assert!(err.contains("identity mismatch"), "{err}");
    }
}
