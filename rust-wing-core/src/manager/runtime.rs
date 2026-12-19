use std::sync::RwLock;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::time::Instant;

use serde::Serialize;

use crate::error::{Result, RustWingError};

use super::RustWing;

// Shared runtime lifecycle state 共享运行时生命周期状态
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
#[repr(u8)]
pub enum RuntimeStatus {
    // Runtime dependencies are still starting 运行时依赖仍在启动
    Starting = 0,
    // Runtime can accept sessions and deliver messages 运行时可接收会话并投递消息
    Running = 1,
    // Runtime has an unhealthy dependency and rejects new sessions 运行时存在不健康依赖并拒绝新会话
    Degraded = 2,
    // Runtime is stopping background tasks and sessions 运行时正在停止后台任务与会话
    Stopping = 3,
    // Runtime has completed shutdown 运行时已完成关闭
    Stopped = 4,
    // Reject new sessions while existing connections and cluster workers stay active 拒绝新会话，已有连接和集群任务继续运行
    Draining = 5,
}

impl RuntimeStatus {
    fn from_u8(value: u8) -> Self {
        match value {
            0 => Self::Starting,
            1 => Self::Running,
            2 => Self::Degraded,
            3 => Self::Stopping,
            4 => Self::Stopped,
            5 => Self::Draining,
            _ => Self::Stopped,
        }
    }
}

// Point-in-time core runtime health 核心运行时健康状态快照
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RuntimeHealth {
    // Current lifecycle status 当前生命周期状态
    pub status: RuntimeStatus,
    // Whether distributed routing is enabled 是否启用分布式路由
    pub cluster_enabled: bool,
    // Whether the current node lease is known to be healthy 当前节点租约是否已知健康
    pub node_lease_healthy: bool,
    // Latest readiness reported by the node subscriber; true without a managed subscriber 节点订阅器最近报告的就绪状态；无托管订阅器时为 true
    pub node_subscriber_ready: bool,
    // Whether session maintenance is configured 是否配置会话维护
    pub maintenance_enabled: bool,
    // Whether the maintenance background task is running 会话维护后台任务是否正在运行
    pub maintenance_running: bool,
    // Latest node lease dependency error or validity failure 最近一次节点租约依赖错误或有效期失效原因
    pub last_error: Option<String>,
}

// Mutable runtime state shared by all manager handles 所有管理器句柄共享的可变运行状态
pub(super) struct RuntimeState {
    status: AtomicU8,
    cluster_enabled: bool,
    // Bound readiness by the last confirmed write's conservative expiry 用最近确认写入的保守过期时刻限制就绪状态
    node_lease_valid_until: RwLock<Option<Instant>>,
    // Unmanaged core runtimes have no subscriber dependency 未托管的核心运行时不依赖订阅器
    node_subscriber_ready: AtomicBool,
    // A reconnect can miss a remote replacement even when the lease stayed healthy 订阅重连期间即使租约健康也可能漏收跨节点替换
    pub(super) reconcile_routes: AtomicBool,
    maintenance_enabled: bool,
    maintenance_running: AtomicBool,
    last_error: RwLock<Option<String>>,
}

impl RuntimeState {
    pub(super) fn new(cluster_enabled: bool, maintenance_enabled: bool) -> Self {
        Self {
            status: AtomicU8::new(RuntimeStatus::Starting as u8),
            cluster_enabled,
            node_lease_valid_until: RwLock::new(None),
            node_subscriber_ready: AtomicBool::new(true),
            reconcile_routes: AtomicBool::new(false),
            maintenance_enabled,
            maintenance_running: AtomicBool::new(false),
            last_error: RwLock::new(None),
        }
    }

    pub(super) fn status(&self) -> RuntimeStatus {
        self.status_with_lease(self.node_lease_healthy())
    }

    fn status_with_lease(&self, node_lease_healthy: bool) -> RuntimeStatus {
        let status = RuntimeStatus::from_u8(self.status.load(Ordering::Acquire));
        if status == RuntimeStatus::Running
            && (!node_lease_healthy || !self.node_subscriber_ready.load(Ordering::Acquire))
        {
            return RuntimeStatus::Degraded;
        }
        status
    }

    pub(super) fn mark_running(&self) {
        self.status
            .store(RuntimeStatus::Running as u8, Ordering::Release);
        self.clear_last_error();
    }

    pub(super) fn mark_stopping(&self) {
        self.status
            .store(RuntimeStatus::Stopping as u8, Ordering::Release);
    }

    fn mark_draining(&self) -> bool {
        // Dependency degradation is derived from Running; never move shutdown backwards 依赖降级由 Running 派生，不得回退关闭阶段
        self.status
            .compare_exchange(
                RuntimeStatus::Running as u8,
                RuntimeStatus::Draining as u8,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
    }

    pub(super) fn mark_stopped(&self) {
        self.maintenance_running.store(false, Ordering::Release);
        self.status
            .store(RuntimeStatus::Stopped as u8, Ordering::Release);
    }

    pub(super) fn mark_node_lease_healthy(&self, valid_until: Instant) {
        *self
            .node_lease_valid_until
            .write()
            .unwrap_or_else(|error| error.into_inner()) = Some(valid_until);
        self.clear_last_error();
    }

    pub(super) fn mark_node_lease_unhealthy(&self, error: impl Into<String>) {
        *self
            .node_lease_valid_until
            .write()
            .unwrap_or_else(|error| error.into_inner()) = None;
        self.set_last_error(error.into());
    }

    pub(super) fn set_maintenance_running(&self, running: bool) {
        self.maintenance_running.store(running, Ordering::Release);
    }

    pub(super) fn snapshot(&self) -> RuntimeHealth {
        let node_lease_healthy = self.node_lease_healthy();
        RuntimeHealth {
            status: self.status_with_lease(node_lease_healthy),
            cluster_enabled: self.cluster_enabled,
            node_lease_healthy,
            node_subscriber_ready: self.node_subscriber_ready.load(Ordering::Acquire),
            maintenance_enabled: self.maintenance_enabled,
            maintenance_running: self.maintenance_running.load(Ordering::Acquire),
            last_error: self
                .last_error
                .read()
                .unwrap_or_else(|error| error.into_inner())
                .clone()
                .or_else(|| {
                    (self.cluster_enabled && !node_lease_healthy)
                        .then(|| "node lease expired or unconfirmed".into())
                }),
        }
    }

    pub(super) fn node_lease_healthy(&self) -> bool {
        !self.cluster_enabled
            || self
                .node_lease_valid_until
                .read()
                .unwrap_or_else(|error| error.into_inner())
                .is_some_and(|deadline| Instant::now() < deadline)
    }

    fn set_last_error(&self, error: String) {
        *self
            .last_error
            .write()
            .unwrap_or_else(|error| error.into_inner()) = Some(error);
    }

    fn clear_last_error(&self) {
        *self
            .last_error
            .write()
            .unwrap_or_else(|error| error.into_inner()) = None;
    }
}

impl RustWing {
    // Irreversibly stop admission without closing existing sessions; call shutdown after traffic propagation 不关闭已有会话且不可逆停止接入；摘流传播后调用 shutdown
    pub fn start_draining(&self) {
        if self.inner.runtime.mark_draining() {
            tracing::info!(event = "runtime_draining", node_id = %self.config().node_id,
                "runtime stopped accepting new sessions");
        }
    }
    // Link adapter subscription readiness to admission across all manager clones 将适配器订阅就绪状态关联到所有管理器句柄的接入检查
    pub fn set_node_subscriber_ready(&self, ready: bool) {
        let runtime = &self.inner.runtime;
        let previous = runtime.node_subscriber_ready.swap(ready, Ordering::AcqRel);
        if ready && !previous {
            runtime.reconcile_routes.store(true, Ordering::Release);
        }
    }

    // Return the current core runtime lifecycle status 返回当前核心运行时生命周期状态
    pub fn runtime_status(&self) -> RuntimeStatus {
        self.inner.runtime.status()
    }

    // Return a point-in-time core runtime health snapshot 返回核心运行时健康状态快照
    pub fn health(&self) -> RuntimeHealth {
        self.inner.runtime.snapshot()
    }

    // Check whether the runtime can accept new sessions 检查运行时是否可接收新会话
    pub fn is_ready(&self) -> bool {
        self.runtime_status() == RuntimeStatus::Running
    }

    pub(super) fn ensure_accepting(&self) -> Result<()> {
        let status = self.runtime_status();
        if status == RuntimeStatus::Running {
            return Ok(());
        }
        Err(RustWingError::RuntimeNotReady(format!("{status:?}")))
    }
}

#[cfg(test)]
mod tests {
    use super::{RuntimeState, RuntimeStatus};

    // Late lease updates and repeated drain calls never restart admission 租约迟到更新与重复摘流不得重启接入
    #[test]
    fn draining_is_irreversible_through_dependency_recovery() {
        let runtime = RuntimeState::new(true, false);
        runtime.mark_running();
        runtime.mark_node_lease_unhealthy("lost");
        runtime.mark_draining();
        runtime.mark_node_lease_healthy(
            std::time::Instant::now() + std::time::Duration::from_secs(30),
        );
        assert_eq!(runtime.status(), RuntimeStatus::Draining);
        runtime.mark_stopping();
        runtime.mark_draining();
        assert_eq!(runtime.status(), RuntimeStatus::Stopping);
    }

    // Dependency recovery must never undo shutdown 依赖恢复不得撤销关闭状态
    #[test]
    fn lease_recovery_preserves_shutdown_state() {
        let runtime = RuntimeState::new(true, false);
        runtime.mark_running();
        runtime.mark_node_lease_unhealthy("lease lost");
        runtime.mark_stopping();
        runtime.mark_node_lease_healthy(
            std::time::Instant::now() + std::time::Duration::from_secs(30),
        );
        assert_eq!(runtime.status(), RuntimeStatus::Stopping);
        runtime.mark_stopped();
        runtime.mark_node_lease_unhealthy("late failure");
        runtime.mark_node_lease_healthy(
            std::time::Instant::now() + std::time::Duration::from_secs(30),
        );
        assert_eq!(runtime.status(), RuntimeStatus::Stopped);
    }

    // Expiry gates admission even when the refresher has not run 刷新任务尚未执行时也通过过期时刻限制接入
    #[test]
    fn expired_confirmed_lease_is_not_ready() {
        let runtime = RuntimeState::new(true, false);
        runtime.mark_running();
        runtime.mark_node_lease_healthy(std::time::Instant::now());
        let health = runtime.snapshot();
        assert_eq!(health.status, RuntimeStatus::Degraded);
        assert!(!health.node_lease_healthy);
        assert!(health.last_error.unwrap().contains("expired"));
    }
}
