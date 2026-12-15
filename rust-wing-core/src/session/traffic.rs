use std::sync::atomic::{AtomicU64, Ordering};

// Aggregate traffic even after individual sessions leave the registry 会话离开注册表后仍保留聚合流量
#[derive(Debug, Default)]
pub(crate) struct TrafficStats {
    pub(crate) enqueued: AtomicU64,
    pub(crate) enqueued_bytes: AtomicU64,
    pub(crate) enqueue_failed: AtomicU64,
    pub(crate) inbound_accepted: AtomicU64,
    pub(crate) inbound_bytes: AtomicU64,
    pub(crate) inbound_rejected: AtomicU64,
    pub(crate) rate_limited: AtomicU64,
    pub(crate) written: AtomicU64,
    pub(crate) written_bytes: AtomicU64,
    pub(crate) write_failed: AtomicU64,
}

impl TrafficStats {
    pub(crate) fn record_enqueue(&self, bytes: usize, success: bool) {
        if success {
            self.enqueued.fetch_add(1, Ordering::Relaxed);
            self.enqueued_bytes
                .fetch_add(bytes as u64, Ordering::Relaxed);
        } else {
            self.enqueue_failed.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn record_inbound(&self, bytes: usize, success: bool, limited: bool) {
        if success {
            self.inbound_accepted.fetch_add(1, Ordering::Relaxed);
            self.inbound_bytes
                .fetch_add(bytes as u64, Ordering::Relaxed);
        } else {
            self.inbound_rejected.fetch_add(1, Ordering::Relaxed);
            if limited {
                self.rate_limited.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}
