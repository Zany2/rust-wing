use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex, Weak};

use tokio::sync::{Notify, oneshot};
use tokio::task::{AbortHandle, JoinHandle};

use crate::{DisconnectCause, Result, RuntimeStatus, RustWingError, Session, SessionId};

use super::{Inner, RustWing};

// Track physical transports independently of the active session index 独立于活跃会话索引跟踪物理传输
#[derive(Default)]
pub(super) struct TransportTasks {
    tasks: Mutex<HashMap<SessionId, AbortHandle>>,
    changed: Notify,
}

impl TransportTasks {
    pub(super) fn len(&self) -> usize {
        self.tasks
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .len()
    }

    pub(super) fn abort_all(&self) {
        for task in self
            .tasks
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .values()
        {
            task.abort();
        }
    }

    pub(super) async fn wait(&self) {
        loop {
            let changed = self.changed.notified();
            if self
                .tasks
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .is_empty()
            {
                return;
            }
            changed.await;
        }
    }
}

// Release transport tracking on completion, cancellation, or panic 完成、取消或 panic 时释放传输跟踪
struct TransportRegistration {
    inner: Weak<Inner>,
    // Retain the session even if the registry entry is removed first 即使注册表条目先被移除也保留会话
    session: Session,
    // Distinguish ordinary return from cancellation or unwinding 区分正常返回与取消或栈展开
    finished: bool,
}

impl Drop for TransportRegistration {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.upgrade() {
            let wing = RustWing { inner };
            let cause = if matches!(
                wing.runtime_status(),
                RuntimeStatus::Stopping | RuntimeStatus::Stopped
            ) {
                DisconnectCause::RuntimeShutdown
            } else if self.finished {
                DisconnectCause::Unregistered
            } else {
                DisconnectCause::TransportError {
                    message: if std::thread::panicking() {
                        "managed session transport panicked"
                    } else {
                        "managed session transport cancelled"
                    }
                    .into(),
                }
            };
            // Preserve explicit integration causes and record cleanup before waking shutdown 保留集成层显式原因，并在唤醒关闭前记录清理责任
            wing.remove_local_session_with_cause(&self.session, cause);
            wing.inner
                .transports
                .tasks
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .remove(self.session.id());
            wing.inner.transports.changed.notify_one();
        } else {
            self.session.close("managed session transport ended");
        }
    }
}

impl RustWing {
    // Manage the full transport lifetime and clean up its session on every exit 托管完整传输生命周期，并在任何退出路径清理会话
    pub fn spawn_session_transport<F>(
        &self,
        session: &Session,
        transport: F,
    ) -> Result<JoinHandle<()>>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let mut tasks = self
            .inner
            .transports
            .tasks
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        self.ensure_accepting()?;
        if session.is_closed() || !self.inner.registry.by_session.contains_key(session.id()) {
            return Err(RustWingError::SessionClosed);
        }
        if tasks.contains_key(session.id()) {
            return Err(RustWingError::InvalidConfig(
                "session already has a managed transport".into(),
            ));
        }
        let runtime = tokio::runtime::Handle::try_current().map_err(|error| {
            RustWingError::InvalidConfig(format!(
                "managed transport requires a Tokio runtime: {error}"
            ))
        })?;
        let registration = TransportRegistration {
            inner: Arc::downgrade(&self.inner),
            session: session.clone(),
            finished: false,
        };
        // A stopped runtime can drop a spawned future synchronously; release the tracking lock before handing it cleanup guards 已停止的运行时可能同步释放 future；交付清理守卫前先释放跟踪锁
        let (start, started) = oneshot::channel::<(F, TransportRegistration)>();
        let task = runtime.spawn(async move {
            let Ok((transport, mut registration)) = started.await else {
                return;
            };
            transport.await;
            registration.finished = true;
        });
        tasks.insert(session.id().clone(), task.abort_handle());
        drop(tasks);
        // If startup was cancelled, drop the transport before its registration 启动被取消时先释放传输，再释放其登记守卫
        let _ = start.send((transport, registration));
        Ok(task)
    }
}

// Abort background work when a shutdown future is cancelled 关闭 future 被取消时中止后台工作
pub(super) struct BackgroundTask(JoinHandle<()>);

impl BackgroundTask {
    pub(super) fn new(task: JoinHandle<()>) -> Self {
        Self(task)
    }

    pub(super) async fn join(mut self, label: &str) -> Result<()> {
        match (&mut self.0).await {
            Ok(()) => Ok(()),
            // A previous shutdown deadline may already have cancelled this task 前一次关闭超时可能已取消该任务
            Err(error) if error.is_cancelled() => Ok(()),
            Err(error) => Err(RustWingError::Cluster(format!("{label} failed: {error}"))),
        }
    }
}

impl Drop for BackgroundTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[cfg(test)]
mod tests {
    use crate::cluster::NoopPublisher;
    use crate::{Cluster, MemoryPresenceStore, RuntimeStatus, RustWing, RustWingConfig};
    use std::{sync::Arc, time::Duration};
    use tokio::sync::Notify;

    // Cleanup added by a retiring transport must be drained before reporting Stopped 退出中的传输新增的清理必须在报告 Stopped 前完成
    #[tokio::test]
    async fn shutdown_drains_cleanup_queued_by_last_transport() {
        let wing = RustWing::with_cluster_checked(
            RustWingConfig::default()
                .with_cluster_enabled(true)
                .with_maintenance_enabled(false),
            Some(Cluster::new(MemoryPresenceStore::new(), NoopPublisher)),
        )
        .await
        .unwrap();
        let accepted = wing.accept_user("alice").await.unwrap();
        let release = Arc::new(Notify::new());
        let transport_release = release.clone();
        let transport_wing = wing.clone();
        let session = accepted.session.clone();
        let transport = wing
            .spawn_session_transport(&accepted.session, async move {
                transport_release.notified().await;
                // Reproduce the late obligation after shutdown's initial cleanup snapshot 模拟关闭首次清理快照之后新增的清理责任
                transport_wing.queue_presence_cleanup(&session);
            })
            .unwrap();
        let stopping_wing = wing.clone();
        let stopping = tokio::spawn(async move { stopping_wing.shutdown().await });
        tokio::time::timeout(Duration::from_secs(1), async {
            while wing.connection_count().unwrap() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(!stopping.is_finished());
        release.notify_one();
        transport.await.unwrap();
        tokio::time::timeout(Duration::from_secs(1), stopping)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(wing.runtime_status(), RuntimeStatus::Stopped);
        assert_eq!(wing.pending_presence_cleanup_count(), 0);
    }
}
