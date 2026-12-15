use std::sync::{Arc, Weak};

use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::error::Result;
use crate::lifecycle::DisconnectCause;
use crate::protocol::OutboundFrame;
use crate::session::Session;

use super::delivery::enqueue_failure_cause;
use super::{Inner, RustWing};

// Keep the diagnostic flag accurate on normal return, cancellation, and panic 正常返回、取消和 panic 时均保持诊断标记准确
struct MaintenanceTaskState(Weak<Inner>);

impl Drop for MaintenanceTaskState {
    fn drop(&mut self) {
        if let Some(inner) = self.0.upgrade() {
            inner.runtime.set_maintenance_running(false);
        }
    }
}

impl RustWing {
    // Start the managed maintenance task when enabled 启动已启用的托管维护任务
    pub(super) fn start_maintenance(&mut self) {
        if !self.inner.config.maintenance.enabled {
            return;
        }
        // Skip background maintenance outside Tokio runtimes 避免在 Tokio 运行时外启动后台维护
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        let (maintenance_stop, stop_rx) = watch::channel(false);
        *self
            .inner
            .maintenance_stop
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = Some(maintenance_stop);
        let task_inner = Arc::downgrade(&self.inner);
        self.inner.runtime.set_maintenance_running(true);
        let task = spawn_maintenance_task(task_inner, stop_rx);
        *self
            .inner
            .maintenance_task
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = Some(task);
    }
}

// Spawn a task that reaps stale sessions 启动任务清理失活会话
fn spawn_maintenance_task(inner: Weak<Inner>, stop_rx: watch::Receiver<bool>) -> JoinHandle<()> {
    let state = MaintenanceTaskState(inner.clone());
    tokio::spawn(async move {
        let _state = state;
        // Independent futures keep backend retry latency out of heartbeat scans 独立 future 避免后端重试延迟影响心跳扫描
        tokio::join!(
            run_session_maintenance(inner.clone(), stop_rx.clone()),
            run_cleanup_maintenance(inner, stop_rx),
        );
    })
}

async fn run_session_maintenance(inner: Weak<Inner>, mut stop_rx: watch::Receiver<bool>) {
    if *stop_rx.borrow() {
        return;
    }
    let Some(first_inner) = inner.upgrade() else {
        return;
    };
    let interval = first_inner.config.maintenance.interval;
    drop(first_inner);

    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            _ = ticker.tick() => {
                let Some(inner) = inner.upgrade() else {
                    break;
                };
                let wing = RustWing { inner };
                // Shutdown can interrupt backend cleanup; its pending route remains retryable 关闭可打断后端清理，待删除路由仍保留以供重试
                tokio::select! {
                    _ = wing.maintain_inactive_sessions() => {},
                    _ = stop_rx.changed() => break,
                }
            }
            changed = stop_rx.changed() => {
                if changed.is_err() || *stop_rx.borrow() {
                    break;
                }
            }
        }
    }
}

async fn run_cleanup_maintenance(inner: Weak<Inner>, mut stop_rx: watch::Receiver<bool>) {
    if *stop_rx.borrow() {
        return;
    }
    let Some(first_inner) = inner.upgrade() else {
        return;
    };
    if first_inner.cluster.is_none() || !first_inner.config.cluster.enabled {
        return;
    }
    let interval = first_inner.config.maintenance.interval;
    drop(first_inner);
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            biased;
            _ = stop_rx.changed() => break,
            _ = ticker.tick() => {
                let Some(inner) = inner.upgrade() else { break; };
                let wing = RustWing { inner };
                tokio::select! {
                    biased;
                    _ = stop_rx.changed() => break,
                    _ = wing.retry_presence_cleanup_batch() => {},
                }
            }
        }
    }
}

impl RustWing {
    // Remove sessions that exceeded the inactivity timeout 移除超过不活跃超时的会话
    pub async fn reap_inactive_sessions(&self) -> Result<usize> {
        let sessions = self.all_sessions();
        let inactive = sessions
            .into_iter()
            .filter(|session| session.is_inactive(self.inner.config.heartbeat_timeout))
            .collect::<Vec<_>>();
        for session in &inactive {
            self.unregister_with_cause(session, DisconnectCause::HeartbeatTimeout)
                .await?;
        }
        Ok(inactive.len())
    }

    // Probe inactive sessions before removing them 探测失活会话后再移除
    async fn maintain_inactive_sessions(&self) -> usize {
        let max_cleanup = self.inner.config.maintenance.max_cleanup_per_tick;
        let max_probe = self.inner.config.maintenance.max_probe_per_tick;
        let max_scan = max_cleanup.saturating_add(max_probe).max(1);
        let sessions = self.next_maintenance_sessions(max_scan);
        let mut removed = 0;
        let mut probed = 0;
        for session in sessions {
            if !session.is_inactive(self.inner.config.heartbeat_timeout) {
                session.clear_probe();
                continue;
            }
            if session.probe_expired(self.inner.config.maintenance.probe_timeout) {
                if removed >= max_cleanup {
                    continue;
                }
                if self
                    .remove_confirmed_inactive_session(
                        &session,
                        DisconnectCause::HeartbeatTimeout,
                        true,
                    )
                    .await
                {
                    removed += 1;
                }
                continue;
            }
            if session.probe_pending() || probed >= max_probe {
                continue;
            }
            probed += 1;
            if let Err(error) = self.send_liveness_probe(&session) {
                if removed >= max_cleanup {
                    continue;
                }
                if self
                    .remove_confirmed_inactive_session(
                        &session,
                        enqueue_failure_cause(&error),
                        false,
                    )
                    .await
                {
                    removed += 1;
                }
            }
        }
        removed
    }

    // Snapshot the next maintenance scan window 获取下一批维护扫描窗口
    fn next_maintenance_sessions(&self, limit: usize) -> Vec<Session> {
        self.inner.registry.next_maintenance_sessions(limit)
    }

    // Send one WebSocket ping as a liveness probe 发送一个 WebSocket Ping 作为存活探测
    fn send_liveness_probe(&self, session: &Session) -> Result<()> {
        session.mark_probe_sent();
        session.enqueue(OutboundFrame::ping(Vec::new()))?;
        self.inner.stats.record_maintenance_probe_sent();
        Ok(())
    }

    // Re-read the exact session before removing it 清理前重新读取精确会话
    async fn remove_confirmed_inactive_session(
        &self,
        session: &Session,
        cause: DisconnectCause,
        require_probe_expired: bool,
    ) -> bool {
        let _operation_guard = self
            .inner
            .registry
            .operation_lock(session.connection_type(), session.user_id())
            .lock()
            .await;
        let current = match self.get_session(session.id()) {
            Ok(Some(current)) => current,
            Ok(None) => return false,
            Err(error) => {
                self.inner
                    .stats
                    .record_maintenance_error(session.id(), &error);
                return false;
            }
        };
        if require_probe_expired && !current.is_inactive(self.inner.config.heartbeat_timeout) {
            current.clear_probe();
            return false;
        }
        if require_probe_expired
            && !current.probe_expired(self.inner.config.maintenance.probe_timeout)
        {
            return false;
        }
        let Some(removed) = self.inner.registry.remove(&current) else {
            return false;
        };
        self.close_removed_session(&removed, cause);
        // Count local removal even if distributed deletion fails or is cancelled 即使分布式删除失败或被取消也统计本地移除
        self.inner.stats.record_maintenance_sessions_reaped(1);
        if let Err(error) = self.remove_session_presence(&removed).await {
            self.inner
                .stats
                .record_maintenance_error(removed.id(), &error);
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use crate::{RustWing, RustWingConfig};

    // Task cancellation must not leave a stale running health flag 任务取消后不得遗留过时的运行健康标记
    #[tokio::test]
    async fn maintenance_health_clears_after_task_abort() {
        let wing = RustWing::new(RustWingConfig::default());
        assert!(wing.health().maintenance_running);
        let task = wing.inner.maintenance_task.lock().unwrap().take().unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(!wing.health().maintenance_running);
        wing.shutdown().await.unwrap();
    }
}
