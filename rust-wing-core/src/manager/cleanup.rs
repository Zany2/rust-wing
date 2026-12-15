use std::ops::Bound::{Excluded, Included};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use tokio::task::JoinSet;

use crate::session::Session;

use super::RustWing;

// Bound both scan work and concurrent backend calls per maintenance pass 限制每轮维护扫描量及并发后端调用数
const CLEANUP_BATCH_SIZE: usize = 16;
const MAX_RETRY_DELAY: Duration = Duration::from_secs(300);

// Freeze the tail of each scan cycle so new arrivals cannot postpone revisits 固定每轮尾部，避免持续新增推迟已有路由复查
#[derive(Default)]
pub(super) struct CleanupCursor {
    last: Option<crate::SessionId>,
    end: Option<crate::SessionId>,
}

pub(super) struct PendingPresenceCleanup {
    pub(super) session: Session,
    // Serialize automatic, explicit, and shutdown deletion of the same route 串行化同一路由的自动、显式及关闭删除
    pub(super) operation: tokio::sync::Mutex<()>,
    retry: Mutex<RetrySchedule>,
}

struct RetrySchedule {
    next_attempt: Instant,
    delay: Duration,
}

impl PendingPresenceCleanup {
    pub(super) fn new(session: Session, interval: Duration) -> Self {
        let delay = interval.max(Duration::from_millis(1)).min(MAX_RETRY_DELAY);
        Self {
            session,
            operation: tokio::sync::Mutex::new(()),
            retry: Mutex::new(RetrySchedule {
                next_attempt: Instant::now() + delay,
                delay,
            }),
        }
    }

    pub(super) fn is_due(&self) -> bool {
        self.retry
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .next_attempt
            <= Instant::now()
    }

    pub(super) fn retry_on_drop(&self) -> RetryOnDrop<'_> {
        RetryOnDrop(self)
    }
}

// Cancellation also defers the next attempt, without discarding the obligation 取消也延后下次尝试，不丢弃清理责任
pub(super) struct RetryOnDrop<'a>(&'a PendingPresenceCleanup);

impl Drop for RetryOnDrop<'_> {
    fn drop(&mut self) {
        let mut retry = self
            .0
            .retry
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        retry.next_attempt = Instant::now() + retry.delay;
        retry.delay = retry.delay.saturating_mul(2).min(MAX_RETRY_DELAY);
    }
}

impl RustWing {
    // A stable ordered cursor bounds scanning and prevents old failures from starving new routes 稳定有序游标限制扫描量，避免旧失败饿死新路由
    pub(super) async fn retry_presence_cleanup_batch(&self) {
        let sessions = {
            let mut cursor = self
                .inner
                .presence_cleanup_cursor
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let pending = self
                .inner
                .pending_presence_cleanup
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let limit = self
                .config()
                .maintenance
                .max_cleanup_per_tick
                .min(CLEANUP_BATCH_SIZE);
            let Some(end) = cursor
                .end
                .clone()
                .or_else(|| pending.keys().last().cloned())
            else {
                return;
            };
            cursor.end = Some(end.clone());
            let entries = match cursor.last.as_ref() {
                Some(last) => pending
                    .range((Excluded(last), Included(&end)))
                    .take(limit)
                    .collect::<Vec<_>>(),
                None => pending.range(..=&end).take(limit).collect(),
            };
            let finished = entries.last().is_none_or(|(last, _)| {
                pending
                    .range((Excluded(*last), Included(&end)))
                    .next()
                    .is_none()
            });
            if finished {
                cursor.last = None;
                cursor.end = None;
            } else {
                cursor.last = entries.last().map(|(id, _)| (*id).clone());
            }
            entries
                .into_iter()
                .filter(|(_, entry)| entry.is_due())
                .map(|(_, entry)| entry.session.clone())
                .collect::<Vec<_>>()
        };
        let mut tasks = JoinSet::new();
        for session in sessions {
            let wing = self.clone();
            tasks.spawn(async move { wing.remove_queued_presence(&session, true).await });
        }
        while tasks.join_next().await.is_some() {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AcceptedSession, Identity, NodeId};

    #[test]
    fn retry_backoff_doubles_and_caps_without_resetting_on_cancellation() {
        let accepted = AcceptedSession::new(
            NodeId::from("test"),
            Identity::default_connection("alice"),
            8,
        );
        let entry = PendingPresenceCleanup::new(accepted.session, Duration::from_secs(1));
        assert!(!entry.is_due());
        for expected in [2, 4, 8, 16, 32, 64, 128, 256, 300, 300] {
            let before = Instant::now();
            let previous_delay = entry.retry.lock().unwrap().delay;
            drop(entry.retry_on_drop());
            let retry = entry.retry.lock().unwrap();
            assert_eq!(retry.delay, Duration::from_secs(expected));
            assert!(retry.next_attempt >= before + previous_delay);
        }
    }

    // Work stays bounded and each frozen cycle finishes despite new tail ids 新尾部标识持续加入时，每轮仍有界且能完成
    #[tokio::test]
    async fn cleanup_cursor_bounds_batches_and_finishes_cycles() {
        let wing = RustWing::with_cluster_checked(
            crate::RustWingConfig::default()
                .with_cluster_enabled(true)
                .with_maintenance_enabled(false),
            Some(crate::Cluster::new(
                crate::MemoryPresenceStore::new(),
                crate::cluster::NoopPublisher,
            )),
        )
        .await
        .unwrap();
        let queue = |count| {
            for _ in 0..count {
                let accepted = AcceptedSession::new(
                    NodeId::from("test"),
                    Identity::default_connection("alice"),
                    8,
                );
                wing.queue_presence_cleanup(&accepted.session);
            }
            for entry in wing.inner.pending_presence_cleanup.lock().unwrap().values() {
                entry.retry.lock().unwrap().next_attempt = Instant::now();
            }
        };
        queue(40);
        wing.retry_presence_cleanup_batch().await;
        assert_eq!(wing.pending_presence_cleanup_count(), 24);
        queue(10);
        wing.retry_presence_cleanup_batch().await;
        assert_eq!(wing.pending_presence_cleanup_count(), 18);
        wing.retry_presence_cleanup_batch().await;
        assert_eq!(wing.pending_presence_cleanup_count(), 10);
        wing.retry_presence_cleanup_batch().await;
        assert_eq!(wing.pending_presence_cleanup_count(), 0);
        wing.shutdown().await.unwrap();
    }
}
