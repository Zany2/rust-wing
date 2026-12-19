// Cluster presence and node lease lifecycle 集群在线状态与节点租约生命周期
use std::collections::HashSet;
use std::future::Future;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};
use std::time::Duration;

use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::cluster::{NodeLease, Route, RouteClaim, RouteRefresh};
use crate::error::{Result, RustWingError};
use crate::identity::{SessionId, uuid_v7_simple};
use crate::lifecycle::DisconnectCause;
use crate::session::Session;

use super::{Inner, RustWing};

// Keep external route operations from holding readers or admission locks indefinitely 防止外部路由操作无限占用读端或接入锁
const PRESENCE_OPERATION_TIMEOUT: Duration = Duration::from_secs(10);

pub(super) async fn presence_operation<T>(
    operation: &'static str,
    future: impl Future<Output = Result<T>>,
) -> Result<T> {
    let started = std::time::Instant::now();
    let result = tokio::time::timeout(PRESENCE_OPERATION_TIMEOUT, future)
        .await
        .unwrap_or(Err(RustWingError::Timeout(operation)));
    match &result {
        Ok(_) => tracing::debug!(
            event = "presence_operation_completed",
            operation,
            elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
            "presence operation completed"
        ),
        Err(error) => tracing::warn!(
            event = "presence_operation_failed",
            operation,
            error_kind = error.kind(),
            elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
            "presence operation failed"
        ),
    }
    result
}

// Unexpected worker termination invalidates the last known healthy lease 任务意外结束时使最近已知健康的租约失效
struct NodeLeaseTaskState(Weak<Inner>);

impl Drop for NodeLeaseTaskState {
    fn drop(&mut self) {
        if let Some(inner) = self.0.upgrade() {
            if !matches!(
                inner.runtime.status(),
                super::RuntimeStatus::Stopping | super::RuntimeStatus::Stopped
            ) {
                inner
                    .runtime
                    .mark_node_lease_unhealthy("node lease refresher stopped");
            }
        }
    }
}

impl RustWing {
    // Atomically claim a distributed route for one session 为一个会话原子仲裁分布式路由
    pub(super) async fn claim_presence(&self, session: &Session) -> Result<RouteClaim> {
        let Some(cluster) = &self.inner.cluster else {
            return Ok(RouteClaim::default());
        };
        if !self.inner.config.cluster.enabled {
            return Ok(RouteClaim::default());
        }

        let route = Route {
            user_id: session.user_id().clone(),
            connection_type: session.connection_type().clone(),
            client_id: session.client_id().cloned(),
            session_id: session.id().clone(),
            node_id: self.inner.config.node_id.clone(),
        };
        presence_operation(
            "presence claim",
            cluster.presence.claim_for_instance(
                route,
                self.inner.config.policy_for(session.connection_type()),
                self.inner.config.cluster.route_ttl,
                &self.inner.instance_id,
            ),
        )
        .await
    }

    // Read ownership without recreating missing or displaced routes 只读核对路由，不重建丢失或被替换的路由
    pub(super) async fn live_session_ids(
        &self,
        candidates: &HashSet<SessionId>,
    ) -> Result<HashSet<SessionId>> {
        let cluster = self
            .inner
            .cluster
            .as_ref()
            .ok_or_else(|| RustWingError::Cluster("missing presence store".into()))?;
        presence_operation(
            "presence ownership lookup",
            cluster.presence.live_session_ids_for_instance(
                &self.config().node_id,
                &self.inner.instance_id,
                candidates,
            ),
        )
        .await
    }

    // Only retire sessions included in the pre-read snapshot 仅移除查询开始前已确认接入的旧会话
    async fn reconcile_routes(&self) -> Result<()> {
        let sessions = self
            .all_sessions()
            .into_iter()
            .filter(|session| session.was_admitted() && !session.is_closed())
            .collect::<Vec<_>>();
        if sessions.is_empty() {
            return Ok(());
        }
        let ids = sessions
            .iter()
            .map(|session| session.id().clone())
            .collect();
        let live = self.live_session_ids(&ids).await?;
        let mut removed = 0;
        for session in sessions {
            if !live.contains(session.id())
                && let Some(old) = self.inner.registry.remove(&session)
            {
                self.close_removed_session(&old, DisconnectCause::Replaced);
                removed += 1;
            }
        }
        tracing::info!(event = "routes_reconciled", node_id = %self.config().node_id,
            checked = ids.len(), removed, "checked local routes after recovery");
        Ok(())
    }

    // Register this runtime instance as the owner of its node id 注册当前运行实例为节点标识持有者
    pub(super) async fn register_node_lease(&self) -> Result<()> {
        let Some(cluster) = &self.inner.cluster else {
            return Ok(());
        };
        if !self.inner.config.cluster.enabled {
            return Ok(());
        }

        // Start the conservative validity window before sending the write 发送写入前开始计算保守有效期
        let ttl = self.inner.config.cluster.node_lease_ttl;
        let valid_until = std::time::Instant::now().checked_add(ttl).ok_or_else(|| {
            RustWingError::InvalidConfig("cluster node_lease_ttl exceeds clock range".into())
        })?;
        let lease = tokio::time::timeout(
            node_lease_refresh_interval(ttl),
            cluster.presence.register_node(
                &self.inner.config.node_id,
                &self.inner.instance_id,
                ttl,
            ),
        )
        .await
        .map_err(|_| RustWingError::Timeout("node lease registration"))??;
        match lease {
            NodeLease::Acquired | NodeLease::Refreshed => {
                let requested = self
                    .inner
                    .runtime
                    .reconcile_routes
                    .swap(false, Ordering::AcqRel);
                if requested
                    || lease == NodeLease::Acquired
                    || !self.inner.runtime.node_lease_healthy()
                {
                    tokio::time::timeout(node_lease_refresh_interval(ttl), self.reconcile_routes())
                        .await
                        .map_err(|_| RustWingError::Timeout("route reconciliation"))??;
                }
                if std::time::Instant::now() >= valid_until {
                    return Err(RustWingError::Timeout("node lease registration"));
                }
                self.inner.runtime.mark_node_lease_healthy(valid_until);
                Ok(())
            }
            NodeLease::Conflict => Err(RustWingError::InvalidConfig(format!(
                "node_id '{}' is already active",
                self.inner.config.node_id.as_str()
            ))),
        }
    }

    // Release this runtime instance's node lease 释放当前运行实例的节点租约
    pub(super) async fn unregister_node_lease(&self) -> Result<()> {
        let Some(cluster) = &self.inner.cluster else {
            return Ok(());
        };
        if !self.inner.config.cluster.enabled {
            return Ok(());
        }

        cluster
            .presence
            .unregister_node(&self.inner.config.node_id, &self.inner.instance_id)
            .await
    }

    // Start the background task that keeps the node lease alive 启动保持节点租约存活的后台任务
    pub(super) fn start_node_lease_refresher(&mut self) {
        if self.inner.cluster.is_none() || !self.inner.config.cluster.enabled {
            return;
        }
        let (lease_stop, stop_rx) = watch::channel(false);
        *self
            .inner
            .lease_stop
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = Some(lease_stop);
        let task_inner = Arc::downgrade(&self.inner);
        let task = spawn_node_lease_refresher(task_inner, stop_rx);
        *self
            .inner
            .lease_task
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = Some(task);
    }

    // Refresh the distributed route for one session 刷新一个会话的分布式路由
    pub(super) async fn touch_presence(&self, session: &Session) -> Result<()> {
        // Stop when no cluster integration exists 不存在集群集成时直接结束
        let Some(cluster) = &self.inner.cluster else {
            return Ok(());
        };
        // Stop when cluster routing is disabled 未启用集群路由时直接结束
        if !self.inner.config.cluster.enabled {
            return Ok(());
        }

        // Extend the current session route lifetime 延长当前会话路由生命周期
        let refresh = presence_operation(
            "presence refresh",
            cluster.presence.touch_for_instance(
                session.connection_type(),
                session.user_id(),
                session.id(),
                self.inner.config.cluster.route_ttl,
                &self.inner.instance_id,
            ),
        )
        .await?;
        if refresh == RouteRefresh::Lost {
            self.unregister_with_cause(session, crate::lifecycle::DisconnectCause::Replaced)
                .await?;
        }
        Ok(())
    }
}

impl Drop for Inner {
    // Signal the lease refresher to stop when the manager is dropped 管理器释放时通知租约刷新任务停止
    fn drop(&mut self) {
        self.transports.abort_all();
        if let Some(lease_stop) = self
            .lease_stop
            .get_mut()
            .unwrap_or_else(|error| error.into_inner())
            .as_ref()
        {
            let _ = lease_stop.send(true);
        }
        if let Some(maintenance_stop) = self
            .maintenance_stop
            .get_mut()
            .unwrap_or_else(|error| error.into_inner())
            .as_ref()
        {
            let _ = maintenance_stop.send(true);
        }
    }
}

// Spawn a task that refreshes the node lease until the manager is dropped 启动任务持续刷新节点租约直到管理器释放
fn spawn_node_lease_refresher(
    inner: Weak<Inner>,
    mut stop_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    let state = NodeLeaseTaskState(inner.clone());
    tokio::spawn(async move {
        let _state = state;
        let Some(first_inner) = inner.upgrade() else {
            return;
        };
        let interval = node_lease_refresh_interval(first_inner.config.cluster.node_lease_ttl);
        drop(first_inner);
        let mut ticker = tokio::time::interval(interval);
        let mut failed_since: Option<std::time::Instant> = None;
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    let Some(inner) = inner.upgrade() else {
                        break;
                    };
                    let wing = RustWing { inner };
                    // Stop signals also interrupt a blocked backend call 停止信号也可打断阻塞的后端调用
                    let result = tokio::select! {
                        result = wing.register_node_lease() => result,
                        _ = stop_rx.changed() => break,
                    };
                    match result {
                        Ok(()) => {
                            if let Some(started) = failed_since.take() {
                                tracing::info!(event = "node_lease_recovered", node_id = %wing.config().node_id,
                                    recovery_ms = started.elapsed().as_secs_f64() * 1000.0, "node lease recovered");
                            }
                        }
                        Err(error) => {
                            wing.inner.runtime.mark_node_lease_unhealthy(error.to_string());
                            if failed_since.is_none() {
                                failed_since = Some(std::time::Instant::now());
                                tracing::warn!(event = "node_lease_failed", node_id = %wing.config().node_id,
                                    error_kind = error.kind(), "node lease refresh failed");
                            }
                        }
                    }
                }
                changed = stop_rx.changed() => {
                    if changed.is_err() || *stop_rx.borrow() {
                        break;
                    }
                }
            }
        }
    })
}

// Renew at one third of the TTL while keeping the timer period nonzero 按 TTL 的三分之一续期并保持定时周期非零
fn node_lease_refresh_interval(ttl: std::time::Duration) -> std::time::Duration {
    (ttl / 3).max(std::time::Duration::from_nanos(1))
}

// Generate a process-local runtime instance id 生成进程级运行实例标识
pub(super) fn generate_instance_id() -> String {
    uuid_v7_simple()
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::node_lease_refresh_interval;
    use crate::cluster::NoopPublisher;
    use crate::{Cluster, MemoryPresenceStore, NodeLease, RustWing, RustWingConfig};

    // Short leases need renewal before their expiration 短租约必须在到期前续期
    #[test]
    fn short_node_lease_refresh_interval_stays_below_ttl() {
        for millis in [1, 30, 60, 100, 150, 299] {
            let ttl = Duration::from_millis(millis);
            let interval = node_lease_refresh_interval(ttl);
            assert_eq!(interval, ttl / 3);
            assert!(interval < ttl);
        }
    }

    // Nanosecond rounding must not create a zero-period Tokio timer 纳秒取整不得产生零周期的 Tokio 定时器
    #[test]
    fn tiny_node_lease_refresh_interval_remains_nonzero() {
        for nanos in 1..=5 {
            let interval = node_lease_refresh_interval(Duration::from_nanos(nanos));
            assert!(!interval.is_zero());
            assert!(interval <= Duration::from_nanos(nanos));
        }
    }

    // Ordinary lease settings retain their existing renewal cadence 常规租约配置保持原有续期频率
    #[test]
    fn default_node_lease_refresh_interval_is_unchanged() {
        let ttl = RustWingConfig::default().cluster.node_lease_ttl;
        assert_eq!(node_lease_refresh_interval(ttl), Duration::from_secs(10));
    }

    // Short live leases continue to fence competing owners and keep session routes 短租约持续阻止竞争实例接管并保留会话路由
    #[tokio::test]
    async fn short_node_lease_survives_until_next_renewal() {
        let wing = RustWing::with_cluster_checked(
            RustWingConfig::default()
                .with_cluster_enabled(true)
                .with_cluster_node_lease_ttl(Duration::from_millis(60))
                .with_maintenance_enabled(false),
            Some(Cluster::new(MemoryPresenceStore::new(), NoopPublisher)),
        )
        .await
        .unwrap();
        let accepted = wing.accept_user("alice").await.unwrap();

        // Let the immediate first tick finish before crossing the initial TTL 让首次立即执行的刷新完成后再跨过初始 TTL
        tokio::task::yield_now().await;
        tokio::time::sleep(Duration::from_millis(80)).await;
        let presence = &wing.inner.cluster.as_ref().unwrap().presence;
        assert!(
            presence
                .locate_session(accepted.session.id())
                .await
                .unwrap()
                .is_some()
        );
        assert_eq!(
            presence
                .register_node(
                    &wing.config().node_id,
                    "competing-instance",
                    Duration::from_secs(1),
                )
                .await
                .unwrap(),
            NodeLease::Conflict
        );
        assert!(wing.is_ready());
        wing.shutdown().await.unwrap();
    }

    // Unexpected lease worker termination must not leave readiness healthy 租约任务意外结束不得继续报告就绪健康
    #[tokio::test]
    async fn lease_health_degrades_after_refresher_abort() {
        let wing = RustWing::with_cluster_checked(
            RustWingConfig::default()
                .with_cluster_enabled(true)
                .with_maintenance_enabled(false),
            Some(Cluster::new(MemoryPresenceStore::new(), NoopPublisher)),
        )
        .await
        .unwrap();
        let task = wing.inner.lease_task.lock().unwrap().take().unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(!wing.health().node_lease_healthy);
        assert!(!wing.is_ready());
        assert!(
            wing.health()
                .last_error
                .unwrap()
                .contains("refresher stopped")
        );
        wing.shutdown().await.unwrap();
    }
}
