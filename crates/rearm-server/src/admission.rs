use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

/// Process-wide admission / memory budgets checked before buffering bodies.
#[derive(Debug)]
pub struct Admission {
    inflight: AtomicUsize,
    inflight_bytes: AtomicUsize,
    connections: AtomicUsize,
    shutting_down: AtomicBool,
    pub max_inflight: usize,
    pub max_inflight_bytes: usize,
    pub max_connections: usize,
}

#[derive(Debug)]
pub enum AdmissionReject {
    ShuttingDown,
    TooManyInflight,
    TooManyBytes,
    TooManyConnections,
}

impl Admission {
    pub fn new(max_inflight: usize, max_inflight_bytes: usize, max_connections: usize) -> Arc<Self> {
        Arc::new(Self {
            inflight: AtomicUsize::new(0),
            inflight_bytes: AtomicUsize::new(0),
            connections: AtomicUsize::new(0),
            shutting_down: AtomicBool::new(false),
            max_inflight: max_inflight.max(1),
            max_inflight_bytes: max_inflight_bytes.max(1),
            max_connections: max_connections.max(1),
        })
    }

    pub fn begin_shutdown(&self) {
        self.shutting_down.store(true, Ordering::SeqCst);
    }

    pub fn is_shutting_down(&self) -> bool {
        self.shutting_down.load(Ordering::Relaxed)
    }

    pub fn try_acquire_connection(self: &Arc<Self>) -> Result<ConnectionGuard, AdmissionReject> {
        if self.is_shutting_down() {
            return Err(AdmissionReject::ShuttingDown);
        }
        loop {
            let cur = self.connections.load(Ordering::Relaxed);
            if cur >= self.max_connections {
                return Err(AdmissionReject::TooManyConnections);
            }
            if self
                .connections
                .compare_exchange(cur, cur + 1, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                return Ok(ConnectionGuard {
                    admission: Arc::clone(self),
                });
            }
        }
    }

    pub fn try_begin_request(
        self: &Arc<Self>,
        reserve_bytes: usize,
    ) -> Result<RequestGuard, AdmissionReject> {
        if self.is_shutting_down() {
            return Err(AdmissionReject::ShuttingDown);
        }

        loop {
            let cur = self.inflight.load(Ordering::Relaxed);
            if cur >= self.max_inflight {
                return Err(AdmissionReject::TooManyInflight);
            }
            if self
                .inflight
                .compare_exchange(cur, cur + 1, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                break;
            }
        }

        if reserve_bytes > 0 {
            loop {
                let cur = self.inflight_bytes.load(Ordering::Relaxed);
                if cur.saturating_add(reserve_bytes) > self.max_inflight_bytes {
                    self.inflight.fetch_sub(1, Ordering::AcqRel);
                    return Err(AdmissionReject::TooManyBytes);
                }
                if self
                    .inflight_bytes
                    .compare_exchange(
                        cur,
                        cur + reserve_bytes,
                        Ordering::AcqRel,
                        Ordering::Relaxed,
                    )
                    .is_ok()
                {
                    break;
                }
            }
        }

        Ok(RequestGuard {
            admission: Arc::clone(self),
            reserved_bytes: reserve_bytes,
        })
    }

}

pub struct ConnectionGuard {
    admission: Arc<Admission>,
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        self.admission.connections.fetch_sub(1, Ordering::AcqRel);
    }
}

pub struct RequestGuard {
    admission: Arc<Admission>,
    reserved_bytes: usize,
}

impl RequestGuard {
    /// Shrink or grow the byte reservation to match the actual buffered body.
    pub fn settle_bytes(&mut self, actual: usize) -> Result<(), AdmissionReject> {
        let reserved = self.reserved_bytes;
        if actual == reserved {
            return Ok(());
        }
        if actual < reserved {
            let sub = reserved - actual;
            self.admission
                .inflight_bytes
                .fetch_sub(sub, Ordering::AcqRel);
            self.reserved_bytes = actual;
            return Ok(());
        }

        let add = actual - reserved;
        loop {
            let cur = self.admission.inflight_bytes.load(Ordering::Relaxed);
            if cur.saturating_add(add) > self.admission.max_inflight_bytes {
                return Err(AdmissionReject::TooManyBytes);
            }
            if self
                .admission
                .inflight_bytes
                .compare_exchange(cur, cur + add, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                self.reserved_bytes = actual;
                return Ok(());
            }
        }
    }
}

impl Drop for RequestGuard {
    fn drop(&mut self) {
        self.admission.inflight.fetch_sub(1, Ordering::AcqRel);
        if self.reserved_bytes > 0 {
            self.admission
                .inflight_bytes
                .fetch_sub(self.reserved_bytes, Ordering::AcqRel);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_when_inflight_full() {
        let a = Admission::new(1, 1024, 10);
        let _g1 = a.try_begin_request(0).unwrap();
        assert!(matches!(
            a.try_begin_request(0),
            Err(AdmissionReject::TooManyInflight)
        ));
    }

    #[test]
    fn rejects_when_bytes_full() {
        let a = Admission::new(10, 100, 10);
        let _g1 = a.try_begin_request(80).unwrap();
        assert!(matches!(
            a.try_begin_request(30),
            Err(AdmissionReject::TooManyBytes)
        ));
    }

    #[test]
    fn shutdown_rejects_new_work() {
        let a = Admission::new(10, 1024, 10);
        a.begin_shutdown();
        assert!(matches!(
            a.try_begin_request(0),
            Err(AdmissionReject::ShuttingDown)
        ));
    }
}
