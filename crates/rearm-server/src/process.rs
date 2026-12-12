//! Process identity for force-kill without holding the worker IPC mutex.
//!
//! A bare PID is not enough (reuse). We store starttime from `/proc/<pid>/stat`
//! when available and refuse to kill when identity no longer matches.

use std::sync::{Mutex, MutexGuard};
use tracing::warn;

/// Supervised OS process identity (pid + optional starttime generation).
#[derive(Debug, Clone)]
pub struct ProcessHandle {
    pid: u32,
    /// Linux `/proc/<pid>/stat` field 22 (starttime). `None` when unavailable.
    starttime: Option<u64>,
}

impl ProcessHandle {
    pub fn from_pid(pid: u32) -> Self {
        Self {
            pid,
            starttime: read_starttime(pid),
        }
    }

    pub fn pid(&self) -> u32 {
        self.pid
    }

    /// True when the cached identity still refers to the same OS process.
    pub fn is_same_process(&self) -> bool {
        match self.starttime {
            Some(expected) => read_starttime(self.pid) == Some(expected),
            None => {
                // No generation available: weak liveness check only.
                #[cfg(unix)]
                unsafe {
                    libc::kill(self.pid as i32, 0) == 0
                }
                #[cfg(not(unix))]
                {
                    true
                }
            }
        }
    }

    /// SIGKILL only if identity still matches. Returns whether a signal was sent.
    pub fn kill_if_same(&self) -> Result<bool, String> {
        if !self.is_same_process() {
            return Err(format!(
                "pid {} identity mismatch (possible reuse); refusing kill",
                self.pid
            ));
        }
        #[cfg(unix)]
        {
            let rc = unsafe { libc::kill(self.pid as i32, libc::SIGKILL) };
            if rc != 0 {
                let err = std::io::Error::last_os_error();
                return Err(format!("kill({}, SIGKILL) failed: {err}", self.pid));
            }
            Ok(true)
        }
        #[cfg(not(unix))]
        {
            Ok(false)
        }
    }
}

/// Per-slot process registry living outside the worker IPC mutex.
#[derive(Debug)]
pub struct ProcessRegistry {
    slots: Vec<Mutex<Option<ProcessHandle>>>,
}

impl ProcessRegistry {
    pub fn new(n: usize) -> Self {
        Self {
            slots: (0..n).map(|_| Mutex::new(None)).collect(),
        }
    }

    fn lock(&self, id: usize) -> Option<MutexGuard<'_, Option<ProcessHandle>>> {
        self.slots.get(id).map(|m| m.lock().unwrap_or_else(|e| e.into_inner()))
    }

    /// Register immediately after spawn/fork (before connect retry).
    pub fn register(&self, id: usize, pid: u32) {
        if let Some(mut slot) = self.lock(id) {
            *slot = Some(ProcessHandle::from_pid(pid));
        }
    }

    pub fn clear(&self, id: usize) {
        if let Some(mut slot) = self.lock(id) {
            *slot = None;
        }
    }

    pub fn get_pid(&self, id: usize) -> Option<u32> {
        self.lock(id)?.as_ref().map(|h| h.pid())
    }

    /// Take the handle and force-kill if identity matches.
    pub fn force_kill(&self, id: usize) -> Result<(), String> {
        let handle = {
            let mut slot = self.lock(id).ok_or_else(|| "invalid worker id".to_string())?;
            slot.take()
        };
        let Some(handle) = handle else {
            return Ok(());
        };
        match handle.kill_if_same() {
            Ok(true) => {
                warn!(worker = id, pid = handle.pid(), "force-killed managed worker");
                Ok(())
            }
            Ok(false) => Ok(()),
            Err(err) => {
                warn!(worker = id, pid = handle.pid(), %err, "force-kill refused or failed");
                Err(err)
            }
        }
    }
}

fn read_starttime(pid: u32) -> Option<u64> {
    #[cfg(unix)]
    {
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
        // comm may contain spaces/parens: find last ')' then split the rest.
        let after = stat.rsplit(')').next()?;
        let fields: Vec<&str> = after.split_whitespace().collect();
        // After ')': state is field 0 of remainder; starttime is field 20 (1-based 22 overall).
        fields.get(20)?.parse().ok()
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_register_clear() {
        let reg = ProcessRegistry::new(2);
        reg.register(0, 1);
        assert_eq!(reg.get_pid(0), Some(1));
        reg.clear(0);
        assert_eq!(reg.get_pid(0), None);
    }

    #[test]
    fn force_kill_missing_is_ok() {
        let reg = ProcessRegistry::new(1);
        assert!(reg.force_kill(0).is_ok());
    }

    #[test]
    fn kill_refuses_stale_starttime_identity() {
        let pid = std::process::id();
        let handle = ProcessHandle {
            pid,
            starttime: Some(0), // impossible generation → treat as reuse
        };
        let err = handle.kill_if_same().unwrap_err();
        assert!(err.contains("identity mismatch"), "{err}");
    }
}
