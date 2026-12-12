use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

/// Peer address for ConnectInfo on admitted TCP connections.
#[derive(Debug, Clone, Copy)]
pub struct ClientAddr(pub SocketAddr);

/// Process-wide admission budgets checked before buffering bodies or accepting work.
#[derive(Debug)]
pub struct Admission {
    inflight: AtomicUsize,
    ingress_bytes: AtomicUsize,
    egress_bytes: AtomicUsize,
    disk_bytes: AtomicUsize,
    connections: AtomicUsize,
    shutting_down: AtomicBool,
    pub max_inflight: usize,
    pub max_ingress_bytes: usize,
    pub max_egress_bytes: usize,
    pub max_disk_bytes: usize,
    pub max_connections: usize,
}

#[derive(Debug)]
pub enum AdmissionReject {
    ShuttingDown,
    TooManyInflight,
    TooManyBytes,
    TooManyEgress,
    TooManyDisk,
    TooManyConnections,
}

impl Admission {
    pub fn new(
        max_inflight: usize,
        max_ingress_bytes: usize,
        max_egress_bytes: usize,
        max_disk_bytes: usize,
        max_connections: usize,
    ) -> Arc<Self> {
        Arc::new(Self {
            inflight: AtomicUsize::new(0),
            ingress_bytes: AtomicUsize::new(0),
            egress_bytes: AtomicUsize::new(0),
            disk_bytes: AtomicUsize::new(0),
            connections: AtomicUsize::new(0),
            shutting_down: AtomicBool::new(false),
            max_inflight: max_inflight.max(1),
            max_ingress_bytes: max_ingress_bytes.max(1),
            max_egress_bytes: max_egress_bytes.max(1),
            max_disk_bytes: max_disk_bytes.max(1),
            max_connections: max_connections.max(1),
        })
    }

    pub fn begin_shutdown(&self) {
        self.shutting_down.store(true, Ordering::SeqCst);
    }

    pub fn is_shutting_down(&self) -> bool {
        self.shutting_down.load(Ordering::SeqCst)
    }

    #[cfg(test)]
    pub fn ingress_bytes(&self) -> usize {
        self.ingress_bytes.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub fn egress_bytes(&self) -> usize {
        self.egress_bytes.load(Ordering::Relaxed)
    }

    /// Accept-level TCP/QUIC connection slot. Linearizes against shutdown.
    pub fn try_acquire_connection(self: &Arc<Self>) -> Result<ConnectionGuard, AdmissionReject> {
        loop {
            if self.is_shutting_down() {
                return Err(AdmissionReject::ShuttingDown);
            }
            let cur = self.connections.load(Ordering::Relaxed);
            if cur >= self.max_connections {
                return Err(AdmissionReject::TooManyConnections);
            }
            if self
                .connections
                .compare_exchange(cur, cur + 1, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                if self.is_shutting_down() {
                    self.connections.fetch_sub(1, Ordering::AcqRel);
                    return Err(AdmissionReject::ShuttingDown);
                }
                return Ok(ConnectionGuard {
                    admission: Arc::clone(self),
                });
            }
        }
    }

    /// Begin a request. `reserve_ingress` is an optional Content-Length pre-charge.
    /// Shutdown rejects *new* requests only; existing guards may still charge.
    pub fn try_begin_request(
        self: &Arc<Self>,
        reserve_ingress: usize,
    ) -> Result<RequestGuard, AdmissionReject> {
        loop {
            if self.is_shutting_down() {
                return Err(AdmissionReject::ShuttingDown);
            }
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

        let mut guard = RequestGuard {
            admission: Arc::clone(self),
            ingress_bytes: 0,
            egress_bytes: 0,
            disk_bytes: 0,
        };

        if reserve_ingress > 0 {
            guard.try_charge_ingress(reserve_ingress)?;
        }

        if self.is_shutting_down() {
            return Err(AdmissionReject::ShuttingDown);
        }

        Ok(guard)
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

/// Holds inflight + ingress/egress RAM + spool disk permits for one request.
/// Must outlive PHP work and response send when the HTTP future may be cancelled.
pub struct RequestGuard {
    admission: Arc<Admission>,
    ingress_bytes: usize,
    egress_bytes: usize,
    disk_bytes: usize,
}

impl RequestGuard {
    pub fn ingress_reserved(&self) -> usize {
        self.ingress_bytes
    }

    /// Charge ingress RAM before copying/extending a body buffer.
    /// Allowed during shutdown so an already-admitted upload can finish draining.
    pub fn try_charge_ingress(&mut self, n: usize) -> Result<(), AdmissionReject> {
        if n == 0 {
            return Ok(());
        }
        loop {
            let cur = self.admission.ingress_bytes.load(Ordering::Relaxed);
            if cur.saturating_add(n) > self.admission.max_ingress_bytes {
                return Err(AdmissionReject::TooManyBytes);
            }
            if self
                .admission
                .ingress_bytes
                .compare_exchange(cur, cur + n, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                self.ingress_bytes = self.ingress_bytes.saturating_add(n);
                return Ok(());
            }
        }
    }

    /// Charge egress RAM for a buffered response before parking/sending.
    pub fn try_charge_egress(&mut self, n: usize) -> Result<(), AdmissionReject> {
        if n == 0 {
            return Ok(());
        }
        loop {
            let cur = self.admission.egress_bytes.load(Ordering::Relaxed);
            if cur.saturating_add(n) > self.admission.max_egress_bytes {
                return Err(AdmissionReject::TooManyEgress);
            }
            if self
                .admission
                .egress_bytes
                .compare_exchange(cur, cur + n, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                self.egress_bytes = self.egress_bytes.saturating_add(n);
                return Ok(());
            }
        }
    }

    /// Split egress ownership so ingress/disk/inflight can drop while the
    /// response body is still held by the transport.
    pub fn take_egress(&mut self) -> EgressGuard {
        let bytes = std::mem::take(&mut self.egress_bytes);
        EgressGuard {
            admission: Arc::clone(&self.admission),
            bytes,
        }
    }

    /// Charge upload spool disk before writing a chunk to a temp file.
    pub fn try_charge_disk(&mut self, n: usize) -> Result<(), AdmissionReject> {
        if n == 0 {
            return Ok(());
        }
        loop {
            let cur = self.admission.disk_bytes.load(Ordering::Relaxed);
            if cur.saturating_add(n) > self.admission.max_disk_bytes {
                return Err(AdmissionReject::TooManyDisk);
            }
            if self
                .admission
                .disk_bytes
                .compare_exchange(cur, cur + n, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                self.disk_bytes = self.disk_bytes.saturating_add(n);
                return Ok(());
            }
        }
    }

    /// Shrink an over-reserved Content-Length ingress charge to the actual size.
    pub fn release_ingress_to(&mut self, actual: usize) {
        if actual >= self.ingress_bytes {
            return;
        }
        let sub = self.ingress_bytes - actual;
        self.admission
            .ingress_bytes
            .fetch_sub(sub, Ordering::AcqRel);
        self.ingress_bytes = actual;
    }
}

impl Drop for RequestGuard {
    fn drop(&mut self) {
        self.admission.inflight.fetch_sub(1, Ordering::AcqRel);
        if self.ingress_bytes > 0 {
            self.admission
                .ingress_bytes
                .fetch_sub(self.ingress_bytes, Ordering::AcqRel);
            self.ingress_bytes = 0;
        }
        if self.egress_bytes > 0 {
            self.admission
                .egress_bytes
                .fetch_sub(self.egress_bytes, Ordering::AcqRel);
            self.egress_bytes = 0;
        }
        if self.disk_bytes > 0 {
            self.admission
                .disk_bytes
                .fetch_sub(self.disk_bytes, Ordering::AcqRel);
            self.disk_bytes = 0;
        }
    }
}

/// Egress RAM permit that must outlive transport send / body drop.
pub struct EgressGuard {
    admission: Arc<Admission>,
    bytes: usize,
}

impl Drop for EgressGuard {
    fn drop(&mut self) {
        if self.bytes > 0 {
            self.admission
                .egress_bytes
                .fetch_sub(self.bytes, Ordering::AcqRel);
            self.bytes = 0;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_when_inflight_full() {
        let a = Admission::new(1, 1024, 1024, 1024, 10);
        let _g1 = a.try_begin_request(0).unwrap();
        assert!(matches!(
            a.try_begin_request(0),
            Err(AdmissionReject::TooManyInflight)
        ));
    }

    #[test]
    fn rejects_when_ingress_full() {
        let a = Admission::new(10, 100, 1024, 1024, 10);
        let _g1 = a.try_begin_request(80).unwrap();
        assert!(matches!(
            a.try_begin_request(30),
            Err(AdmissionReject::TooManyBytes)
        ));
    }

    #[test]
    fn charges_ingress_per_chunk() {
        let a = Admission::new(10, 100, 1024, 1024, 10);
        let mut g = a.try_begin_request(0).unwrap();
        g.try_charge_ingress(60).unwrap();
        assert!(matches!(
            g.try_charge_ingress(50),
            Err(AdmissionReject::TooManyBytes)
        ));
        assert_eq!(a.ingress_bytes(), 60);
    }

    #[test]
    fn charges_disk_separately() {
        let a = Admission::new(10, 1024, 1024, 100, 10);
        let mut g = a.try_begin_request(0).unwrap();
        g.try_charge_disk(80).unwrap();
        assert!(matches!(
            g.try_charge_disk(30),
            Err(AdmissionReject::TooManyDisk)
        ));
        g.try_charge_ingress(500).unwrap();
        assert_eq!(g.ingress_reserved(), 500);
    }

    #[test]
    fn charges_egress() {
        let a = Admission::new(10, 1024, 50, 1024, 10);
        let mut g = a.try_begin_request(0).unwrap();
        g.try_charge_egress(40).unwrap();
        assert!(matches!(
            g.try_charge_egress(20),
            Err(AdmissionReject::TooManyEgress)
        ));
        assert_eq!(a.egress_bytes(), 40);
    }

    #[test]
    fn take_egress_transfers_without_double_release() {
        let a = Admission::new(10, 1024, 100, 1024, 10);
        let mut g = a.try_begin_request(0).unwrap();
        g.try_charge_egress(40).unwrap();
        let egress = g.take_egress();
        drop(g);
        assert_eq!(a.egress_bytes(), 40);
        drop(egress);
        assert_eq!(a.egress_bytes(), 0);
    }

    #[test]
    fn shutdown_rejects_new_but_allows_charge_on_existing() {
        let a = Admission::new(10, 1024, 1024, 1024, 10);
        let mut g = a.try_begin_request(0).unwrap();
        a.begin_shutdown();
        assert!(matches!(
            a.try_begin_request(0),
            Err(AdmissionReject::ShuttingDown)
        ));
        // Already admitted work may still grow within budget.
        g.try_charge_ingress(100).unwrap();
        g.try_charge_disk(50).unwrap();
    }

    #[test]
    fn connection_limit() {
        let a = Admission::new(10, 1024, 1024, 1024, 1);
        let _c = a.try_acquire_connection().unwrap();
        assert!(matches!(
            a.try_acquire_connection(),
            Err(AdmissionReject::TooManyConnections)
        ));
    }

    #[test]
    fn release_ingress_to_shrinks() {
        let a = Admission::new(10, 1000, 1024, 1024, 10);
        let mut g = a.try_begin_request(500).unwrap();
        assert_eq!(a.ingress_bytes(), 500);
        g.release_ingress_to(120);
        assert_eq!(a.ingress_bytes(), 120);
        assert_eq!(g.ingress_reserved(), 120);
    }
}
