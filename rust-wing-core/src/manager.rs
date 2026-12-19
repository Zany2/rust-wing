use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::{broadcast, watch};
use tokio::task::JoinHandle;

use crate::cluster::Cluster;
use crate::config::RustWingConfig;
use crate::error::{Result, RustWingError};
use crate::identity::{Identity, SessionId, UserId};
use crate::lifecycle::{DisconnectCause, SessionEvent};
use crate::protocol::{
    DEFAULT_PROTOCOL_VERSION, HEARTBEAT_EVENT, HeartbeatAckData, HeartbeatData, MessageType,
    WsMessage, now_millis,
};
use crate::session::{AcceptedSession, Session};

mod cleanup;
mod cluster_room;
mod delivery;
mod disconnect;
mod events;
mod maintenance;
mod presence;
mod query;
mod registry;
mod room;
mod runtime;
mod stats;
mod transport;

use cleanup::{CleanupCursor, PendingPresenceCleanup};
use presence::generate_instance_id;
use registry::Registry;
pub(crate) use room::RoomIndex;
use runtime::RuntimeState;
pub use runtime::{RuntimeHealth, RuntimeStatus};
use stats::RuntimeStats;
pub use stats::StatsSnapshot;
use transport::{BackgroundTask, TransportTasks};

// Bound default shutdown even when a dependency stalls 依赖停滞时也限制默认关闭等待时间
const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);
// Retry route removal within a finite per-attempt deadline 在有限单次期限内重试路由删除
const PRESENCE_CLEANUP_TIMEOUT: Duration = Duration::from_secs(1);
const PRESENCE_CLEANUP_ATTEMPTS: usize = 3;

// Main connection manager 主连接管理器
#[derive(Clone)]
pub struct RustWing {
    // Shared manager state 共享管理器状态
    pub(crate) inner: Arc<Inner>,
}

// Internal manager state 内部管理器状态
pub(super) struct Inner {
    // Fail fast before allocating sessions or waiting on user locks 分配会话或等待用户锁前快速拒绝过载
    admission_slots: tokio::sync::Semaphore,
    connection_slots: Arc<tokio::sync::Semaphore>,
    // Normalized runtime configuration 归一化后的运行配置
    config: RustWingConfig,
    // Optional cluster dependencies 可选集群依赖
    cluster: Option<Cluster>,
    // Local session registry 本地会话注册表
    registry: Registry,
    // Non-blocking session lifecycle event channel 非阻塞会话生命周期事件通道
    session_events: broadcast::Sender<SessionEvent>,
    // Runtime counters for lightweight observability 轻量可观测性使用的运行计数器
    stats: RuntimeStats,
    // Runtime instance identifier used for node lease ownership 用于节点租约归属的运行实例标识
    instance_id: String,
    // Stop signal for the background node lease refresher 节点租约后台刷新任务的停止信号
    lease_stop: Mutex<Option<watch::Sender<bool>>>,
    // Managed node lease refresher task 托管的节点租约刷新任务
    lease_task: Mutex<Option<JoinHandle<()>>>,
    // Stop signal for the background maintenance task 后台维护任务的停止信号
    maintenance_stop: Mutex<Option<watch::Sender<bool>>>,
    // Managed session maintenance task 托管的会话维护任务
    maintenance_task: Mutex<Option<JoinHandle<()>>>,
    // Shared runtime lifecycle and health state 共享运行时生命周期与健康状态
    runtime: RuntimeState,
    // Serialize repeated shutdown requests 串行化重复关闭请求
    shutdown_lock: tokio::sync::Mutex<()>,
    // Drain in-flight admissions before shutdown snapshots sessions 关闭获取会话快照前等待接入操作结束
    admission_lock: tokio::sync::RwLock<()>,
    // Transports remain tracked after their sessions leave the registry 会话离开注册表后仍跟踪其传输任务
    transports: TransportTasks,
    // Retain failed or cancelled cleanups for automatic and explicit retries 保留失败或取消的清理，供自动及显式重试
    pending_presence_cleanup: Mutex<BTreeMap<SessionId, Arc<PendingPresenceCleanup>>>,
    presence_cleanup_cursor: Mutex<CleanupCursor>,
}

// An unfinished admission must also roll back when its future is dropped 未完成接入的 future 被释放时也必须回滚
struct PendingAdmission {
    wing: RustWing,
    session: Option<Session>,
}

impl PendingAdmission {
    fn disarm(&mut self) {
        self.session = None;
    }
}

impl Drop for PendingAdmission {
    fn drop(&mut self) {
        if let Some(session) = self.session.take() {
            self.wing.inner.registry.remove(&session);
            session.close("session admission cancelled");
            // Persist the cleanup obligation before scheduling asynchronous deletion 调度异步删除前先保留清理责任
            self.wing.spawn_presence_cleanup(session);
        }
    }
}

// Unconfirmed startup may already have acquired a lease 未确认的启动也可能已经获取租约
struct PendingStartup(Option<RustWing>);

impl PendingStartup {
    async fn rollback(&mut self, error: RustWingError) -> RustWingError {
        let result = match &self.0 {
            Some(wing) => wing.shutdown().await,
            None => return error,
        };
        self.0 = None;
        match result {
            Ok(_) => error,
            Err(cleanup) => RustWingError::Cluster(format!(
                "startup failed: {error}; startup rollback failed: {cleanup}"
            )),
        }
    }
}

impl Drop for PendingStartup {
    fn drop(&mut self) {
        if let Some(wing) = self.0.take() {
            wing.inner.runtime.mark_stopping();
            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                runtime.spawn(async move {
                    let _ = wing.shutdown().await;
                });
            }
        }
    }
}

// Delivery result split by local and remote routing 本地与远程路由拆分后的投递结果
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DeliveryReport {
    /// Local queue accepts for data frames, or sessions removed for Close 数据帧本地入队数或关闭帧注销的会话数
    pub local_sessions: usize,
    /// Successful node publishes, without client acknowledgements 远端节点发布成功数，不代表客户端确认
    pub remote_nodes: usize,
    /// Failed node publishes, including timeouts with unknown outcomes 发布失败的节点数，包括结果未知的超时
    pub remote_failures: usize,
}

impl DeliveryReport {
    /// Sum of local sessions and remote nodes. Do not use as a client receipt count 本地会话与远端节点数之和，不能用作客户端收件数
    pub fn delivered(&self) -> usize {
        self.local_sessions + self.remote_nodes
    }

    // Count all remote publish attempts 统计全部远端发布尝试
    pub fn remote_attempts(&self) -> usize {
        self.remote_nodes + self.remote_failures
    }
}

impl RustWing {
    // Create a standalone manager 创建独立管理器
    pub fn new(config: RustWingConfig) -> Self {
        let mut wing = Self::assemble(config, None);
        wing.start_maintenance();
        wing.inner.runtime.mark_running();
        wing
    }

    // Create a manager by assembling the configured backend 按配置组装后端并创建管理器
    pub async fn from_config(config: RustWingConfig) -> Result<Self> {
        let config = config.normalized();
        config.validate()?;
        if !config.cluster.enabled {
            let mut wing = Self::assemble(config, None);
            wing.start_maintenance();
            wing.inner.runtime.mark_running();
            return Ok(wing);
        }

        Err(RustWingError::InvalidConfig(
            "cluster.enabled requires adapter-provided cluster dependencies".into(),
        ))
    }

    // Assemble a manager before checked startup 供校验式启动使用的管理器组装方法
    fn assemble(config: RustWingConfig, cluster: Option<Cluster>) -> Self {
        let config = config.normalized();
        let cluster_enabled = config.cluster.enabled;
        let maintenance_enabled = config.maintenance.enabled;
        let (session_events, _) = broadcast::channel(config.session_event_capacity);
        Self {
            inner: Arc::new(Inner {
                admission_slots: tokio::sync::Semaphore::new(
                    config
                        .limits
                        .max_concurrent_admissions
                        .min(tokio::sync::Semaphore::MAX_PERMITS),
                ),
                connection_slots: Arc::new(tokio::sync::Semaphore::new(
                    config
                        .limits
                        .max_connections
                        .min(tokio::sync::Semaphore::MAX_PERMITS),
                )),
                config,
                cluster,
                registry: Registry::default(),
                session_events,
                stats: RuntimeStats::default(),
                instance_id: generate_instance_id(),
                lease_stop: Mutex::new(None),
                lease_task: Mutex::new(None),
                maintenance_stop: Mutex::new(None),
                maintenance_task: Mutex::new(None),
                runtime: RuntimeState::new(cluster_enabled, maintenance_enabled),
                shutdown_lock: tokio::sync::Mutex::new(()),
                admission_lock: tokio::sync::RwLock::new(()),
                transports: TransportTasks::default(),
                pending_presence_cleanup: Mutex::new(BTreeMap::new()),
                presence_cleanup_cursor: Mutex::new(CleanupCursor::default()),
            }),
        }
    }

    // Create a manager and validate the node lease before use 创建管理器并在使用前校验节点租约
    pub async fn with_cluster_checked(
        config: RustWingConfig,
        cluster: Option<Cluster>,
    ) -> Result<Self> {
        let config = config.normalized();
        config.validate()?;
        if config.cluster.enabled && cluster.is_none() {
            return Err(RustWingError::InvalidConfig(
                "cluster.enabled requires cluster dependencies".into(),
            ));
        }
        if config.cluster.enabled && tokio::runtime::Handle::try_current().is_err() {
            return Err(RustWingError::InvalidConfig(
                "cluster startup requires a Tokio runtime".into(),
            ));
        }
        let mut wing = Self::assemble(config, cluster);
        let mut pending = PendingStartup(Some(wing.clone()));
        if let Err(error) = wing.register_node_lease().await {
            return Err(pending.rollback(error).await);
        }
        wing.start_maintenance();
        wing.inner.runtime.mark_running();
        wing.start_node_lease_refresher();
        pending.0 = None;
        Ok(wing)
    }

    // Borrow the normalized runtime configuration 借用归一化后的运行配置
    pub fn config(&self) -> &RustWingConfig {
        &self.inner.config
    }

    // Accept a new client session 接收新的客户端会话
    pub async fn accept(&self, identity: Identity) -> Result<AcceptedSession> {
        self.ensure_accepting()?;
        let _admission_slot = self
            .inner
            .admission_slots
            .try_acquire()
            .map_err(|_| RustWingError::CapacityExceeded("concurrent admissions"))?;
        let _admission_guard = self.inner.admission_lock.read().await;
        let _operation_guard = self
            .inner
            .registry
            .operation_lock(&identity.connection_type, &identity.user_id)
            .lock()
            .await;
        self.ensure_accepting()?;
        let connection_slot = self
            .inner
            .connection_slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| RustWingError::CapacityExceeded("connections"))?;
        let accepted = AcceptedSession::with_limits(
            self.inner.config.node_id.clone(),
            identity,
            self.inner.config.write_queue_capacity,
            self.inner.config.limits.clone(),
            Some(connection_slot),
            self.inner.stats.traffic.clone(),
        );
        let mut pending = PendingAdmission {
            wing: self.clone(),
            session: Some(accepted.session.clone()),
        };

        let replaced = self.insert_session(accepted.session.clone());
        for session in replaced {
            let _ = self
                .finalize_removed_session(&session, DisconnectCause::Replaced)
                .await;
        }

        let claim = match self.claim_presence(&accepted.session).await {
            Ok(claim) => claim,
            Err(error) => {
                self.rollback_unaccepted_session(&accepted.session, "presence claim failed")
                    .await;
                pending.disarm();
                return Err(error);
            }
        };

        if let Err(error) = self.close_displaced_cluster_sessions(claim.displaced).await {
            self.rollback_unaccepted_session(
                &accepted.session,
                "cluster session replacement failed",
            )
            .await;
            pending.disarm();
            return Err(error);
        }

        if let Err(error) = self.confirm_admission(&accepted.session) {
            self.rollback_unaccepted_session(&accepted.session, "session admission failed")
                .await;
            pending.disarm();
            return Err(error);
        }

        pending.disarm();
        Ok(accepted)
    }

    // Serialize admission and its event with synchronous removal 接入确认及事件发布与同步移除互斥
    fn confirm_admission(&self, session: &Session) -> Result<()> {
        let registry = &self.inner.registry;
        let _guard = registry.mutation_guard(session.connection_type(), session.user_id());
        self.ensure_accepting()?;
        let snapshot = session.snapshot();
        if !registry.by_session.contains_key(session.id()) || !session.try_admit() {
            return Err(RustWingError::SessionClosed);
        }
        self.emit_session_event(SessionEvent::Connected { session: snapshot });
        Ok(())
    }

    // Accept a new user session in the default connection system 接收默认连接体系中的用户会话
    pub async fn accept_user(&self, user_id: impl Into<UserId>) -> Result<AcceptedSession> {
        self.accept(Identity::default_connection(user_id)).await
    }

    // Accept a new user client session in the default connection system 接收默认连接体系中的用户客户端会话
    pub async fn accept_client(
        &self,
        user_id: impl Into<UserId>,
        client_id: impl Into<crate::identity::ClientId>,
    ) -> Result<AcceptedSession> {
        self.accept(Identity::default_connection(user_id).with_client(client_id))
            .await
    }

    // Gracefully unregister local sessions and release the node lease 优雅注销本地会话并释放节点租约
    pub async fn shutdown(&self) -> Result<usize> {
        self.shutdown_with_timeout(DEFAULT_SHUTDOWN_TIMEOUT).await
    }

    // Bound the whole shutdown; incomplete cleanup stays retryable in Stopping 限制整个关闭流程；未完成的清理保留在 Stopping 状态以供重试
    pub async fn shutdown_with_timeout(&self, timeout: Duration) -> Result<usize> {
        let deadline = tokio::time::Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| {
                RustWingError::InvalidConfig("shutdown timeout exceeds clock range".into())
            })?;
        let _shutdown_guard = tokio::time::timeout_at(deadline, self.inner.shutdown_lock.lock())
            .await
            .map_err(|_| RustWingError::Timeout("runtime shutdown"))?;
        if self.runtime_status() == RuntimeStatus::Stopped {
            return Ok(0);
        }
        self.inner.runtime.mark_stopping();

        // Notify sockets before waiting on admission or infrastructure 先通知 socket，再等待接入或基础设施
        let sessions = self.all_sessions();
        let session_count = sessions.len();
        for session in sessions {
            session.close(DisconnectCause::RuntimeShutdown.close_reason());
        }
        match tokio::time::timeout_at(deadline, self.shutdown_inner(session_count)).await {
            Ok(result) => result,
            Err(_) => {
                self.inner.transports.abort_all();
                for task in [&self.inner.lease_task, &self.inner.maintenance_task] {
                    if let Some(task) = task
                        .lock()
                        .unwrap_or_else(|error| error.into_inner())
                        .as_ref()
                    {
                        task.abort();
                    }
                }
                Err(RustWingError::Timeout("runtime shutdown"))
            }
        }
    }

    async fn shutdown_inner(&self, session_count: usize) -> Result<usize> {
        let _admission_guard = self.inner.admission_lock.write().await;

        if let Some(lease_stop) = self
            .inner
            .lease_stop
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .as_ref()
        {
            let _ = lease_stop.send(true);
        }
        if let Some(maintenance_stop) = self
            .inner
            .maintenance_stop
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .as_ref()
        {
            let _ = maintenance_stop.send(true);
        }

        let lease_task = self
            .inner
            .lease_task
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take()
            .map(BackgroundTask::new);
        let maintenance_task = self
            .inner
            .maintenance_task
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take()
            .map(BackgroundTask::new);
        let mut first_error = None;
        if let Some(task) = lease_task {
            if let Err(error) = task.join("node lease task").await {
                first_error = Some(error);
            }
        }
        if let Some(task) = maintenance_task {
            if let Err(error) = task.join("maintenance task").await {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }

        if let Err(error) = self.retry_presence_cleanup().await {
            first_error.get_or_insert(error);
        }
        let sessions = self.all_sessions();
        for session in &sessions {
            if let Err(error) = self
                .unregister_with_cause(session, DisconnectCause::RuntimeShutdown)
                .await
            {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
        self.inner.transports.wait().await;
        // A transport may enqueue cleanup after the first snapshot 传输可能在首次快照后新增清理责任
        if let Err(error) = self.retry_presence_cleanup().await {
            first_error.get_or_insert(error);
        }
        if let Err(error) = self.unregister_node_lease().await {
            if first_error.is_none() {
                first_error = Some(error);
            }
        }
        match first_error {
            Some(error) => Err(error),
            None => {
                self.inner.runtime.mark_stopped();
                Ok(session_count)
            }
        }
    }

    // Remove one session from local and cluster state 从本地与集群状态中移除一个会话
    pub async fn unregister(&self, session: &Session) -> Result<()> {
        self.unregister_with_cause(session, DisconnectCause::Unregistered)
            .await
            .map(|_| ())
    }

    // Remove one session with an explicit lifecycle cause 使用明确生命周期原因移除一条会话
    pub async fn unregister_with_cause(
        &self,
        session: &Session,
        cause: DisconnectCause,
    ) -> Result<bool> {
        let _operation_guard = self
            .inner
            .registry
            .operation_lock(session.connection_type(), session.user_id())
            .lock()
            .await;
        self.unregister_with_cause_unlocked(session, cause).await
    }

    // Remove one session while its user operation lock is already held 用户操作锁已持有时移除一条会话
    async fn unregister_with_cause_unlocked(
        &self,
        session: &Session,
        cause: DisconnectCause,
    ) -> Result<bool> {
        let Some(removed) = self.inner.registry.remove(session) else {
            if self
                .inner
                .pending_presence_cleanup
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .contains_key(session.id())
            {
                self.remove_queued_session_presence(session).await?;
            }
            return Ok(false);
        };
        self.finalize_removed_session(&removed, cause).await?;
        Ok(true)
    }

    async fn finalize_removed_session(
        &self,
        session: &Session,
        cause: DisconnectCause,
    ) -> Result<()> {
        self.close_removed_session(session, cause);
        self.remove_session_presence(session).await
    }

    pub(super) fn remove_local_session_with_cause(
        &self,
        session: &Session,
        cause: DisconnectCause,
    ) -> bool {
        let Some(removed) = self.inner.registry.remove(session) else {
            return false;
        };
        self.close_removed_session(&removed, cause);
        // Pending admission owns rollback after the in-flight claim finishes 待接入会话由接入流程在仲裁结束后回滚
        if removed.was_admitted() {
            self.spawn_presence_cleanup(removed);
        }
        true
    }

    // Keep cleanup obligations durable in memory without spawning one task per session 保留内存清理责任，不为每条会话生成任务
    fn remove_local_session_and_queue_cleanup(
        &self,
        session: &Session,
        cause: DisconnectCause,
    ) -> bool {
        let Some(removed) = self.inner.registry.remove(session) else {
            return false;
        };
        self.close_removed_session(&removed, cause);
        if self.inner.cluster.is_some() && self.inner.config.cluster.enabled {
            self.queue_presence_cleanup(&removed);
        }
        true
    }

    // Schedule distributed route cleanup for synchronous compatibility paths 为同步兼容路径安排分布式路由清理
    fn spawn_presence_cleanup(&self, session: Session) {
        if self.inner.cluster.is_none() || !self.inner.config.cluster.enabled {
            return;
        }
        self.queue_presence_cleanup(&session);
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let wing = self.clone();
        runtime.spawn(async move {
            let _ = wing.remove_queued_session_presence(&session).await;
        });
    }

    fn close_removed_session(&self, session: &Session, cause: DisconnectCause) {
        if matches!(&cause, DisconnectCause::OutboundQueueFull) {
            self.inner.stats.record_queue_full_disconnect();
        }
        session.close(cause.close_reason());
        if !session.was_admitted() {
            return;
        }
        self.emit_session_event(SessionEvent::Disconnected {
            session: session.snapshot(),
            cause,
        });
    }

    async fn rollback_unaccepted_session(&self, session: &Session, reason: &str) {
        let _ = self.inner.registry.remove(session);
        session.close(reason);
        let _ = self.remove_session_presence(session).await;
    }

    async fn remove_session_presence(&self, session: &Session) -> Result<()> {
        if self.inner.cluster.is_some() && self.inner.config.cluster.enabled {
            self.queue_presence_cleanup(session);
        }
        self.remove_queued_session_presence(session).await
    }

    // Replays must not recreate an obligation another cleanup already completed 重试不得重建其他清理已完成的责任
    async fn remove_queued_session_presence(&self, session: &Session) -> Result<()> {
        self.remove_queued_presence(session, false).await
    }

    async fn remove_queued_presence(&self, session: &Session, background: bool) -> Result<()> {
        let entry = self
            .inner
            .pending_presence_cleanup
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(session.id())
            .cloned();
        let Some(entry) = entry else {
            return Ok(());
        };
        let _operation = if background {
            // Background work skips busy routes rather than queueing behind explicit calls 后台跳过忙碌路由，不排队阻塞显式调用
            let Ok(guard) = entry.operation.try_lock() else {
                return Ok(());
            };
            if !entry.is_due() {
                return Ok(());
            }
            guard
        } else {
            entry.operation.lock().await
        };
        if !self
            .inner
            .pending_presence_cleanup
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .contains_key(session.id())
        {
            return Ok(());
        }
        let _retry = entry.retry_on_drop();
        if let Some(cluster) = &self.inner.cluster {
            if self.inner.config.cluster.enabled {
                for attempt in 0..PRESENCE_CLEANUP_ATTEMPTS {
                    if attempt > 0 {
                        self.inner.stats.record_presence_cleanup_retry();
                    }
                    let result = tokio::time::timeout(
                        PRESENCE_CLEANUP_TIMEOUT,
                        cluster.presence.remove(
                            session.connection_type(),
                            session.user_id(),
                            session.id(),
                        ),
                    )
                    .await
                    .unwrap_or(Err(RustWingError::Timeout("presence cleanup")));
                    match result {
                        Ok(()) => {
                            self.inner
                                .pending_presence_cleanup
                                .lock()
                                .unwrap_or_else(|error| error.into_inner())
                                .remove(session.id());
                            return Ok(());
                        }
                        Err(error) if attempt + 1 == PRESENCE_CLEANUP_ATTEMPTS => {
                            self.inner
                                .stats
                                .record_presence_cleanup_failure(session.id(), &error);
                            return Err(error);
                        }
                        Err(_) => {
                            tokio::time::sleep(Duration::from_millis(50 * (attempt as u64 + 1)))
                                .await
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn queue_presence_cleanup(&self, session: &Session) {
        self.inner
            .pending_presence_cleanup
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .entry(session.id().clone())
            .or_insert_with(|| {
                Arc::new(PendingPresenceCleanup::new(
                    session.clone(),
                    self.config().maintenance.interval,
                ))
            });
    }

    // Count exact routes still awaiting successful removal 统计仍等待成功删除的精确路由
    pub fn pending_presence_cleanup_count(&self) -> usize {
        self.inner
            .pending_presence_cleanup
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .len()
    }

    // Retry retained routes without repeating disconnect lifecycle events 重试保留的路由且不重复断开生命周期事件
    pub async fn retry_presence_cleanup(&self) -> Result<usize> {
        let sessions = self
            .inner
            .pending_presence_cleanup
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .values()
            .map(|entry| entry.session.clone())
            .collect::<Vec<_>>();
        let mut first_error = None;
        for session in &sessions {
            if let Err(error) = self.remove_queued_session_presence(session).await {
                first_error.get_or_insert(error);
            }
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(sessions.len()),
        }
    }

    // Refresh activity and cluster presence 刷新活跃状态与集群在线状态
    pub async fn touch(&self, session: &Session) -> Result<()> {
        session.mark_active();
        self.touch_presence(session).await?;
        Ok(())
    }

    /// Call after Session::check_inbound. Returns false for application text 入站限额检查后调用，业务文本返回 false
    pub async fn try_handle_heartbeat_text(&self, session: &Session, text: &str) -> Result<bool> {
        let Ok(mut message) = serde_json::from_str::<WsMessage>(text) else {
            return Ok(false);
        };
        if message.message_type != MessageType::Heartbeat
            && message.event.as_deref() != Some(HEARTBEAT_EVENT)
        {
            return Ok(false);
        }
        if message.version != DEFAULT_PROTOCOL_VERSION {
            return Err(RustWingError::UnsupportedProtocolVersion(message.version));
        }
        let client_time = message
            .data
            .take()
            .and_then(|data| serde_json::from_value::<HeartbeatData>(data).ok())
            .and_then(|data| data.client_time)
            .or(message.client_time);
        let ack = self.handle_heartbeat(session, client_time).await?;
        // Refresh may have fenced a displaced session 续期可能已关闭被替换的会话
        if !session.is_closed() {
            let reply = WsMessage {
                message_type: MessageType::HeartbeatAck,
                event: Some(HEARTBEAT_EVENT.into()),
                code: None,
                message: None,
                server_time: Some(now_millis()),
                data: Some(serde_json::to_value(ack)?),
                ..message
            };
            session.enqueue(reply.to_text_frame()?)?;
        }
        Ok(true)
    }

    // Record a heartbeat and build its acknowledgement 记录心跳并构建确认消息
    pub async fn handle_heartbeat(
        &self,
        session: &Session,
        client_heartbeat_time: Option<i64>,
    ) -> Result<HeartbeatAckData> {
        session.mark_heartbeat(client_heartbeat_time);
        self.touch_presence(session).await?;
        let snapshot = session.snapshot();
        Ok(HeartbeatAckData {
            client_heartbeat_time: snapshot.client_heartbeat_time,
            server_heartbeat_time: snapshot.last_heartbeat_time,
            last_heartbeat_time: snapshot.last_heartbeat_time,
            heartbeat_interval_ms: self.inner.config.heartbeat_interval.as_millis() as u64,
            heartbeat_timeout_ms: self.inner.config.heartbeat_timeout.as_millis() as u64,
        })
    }

    // Insert a session and return sessions displaced by policy 插入会话并返回被策略替换的会话
    fn insert_session(&self, session: Session) -> Vec<Session> {
        self.inner.registry.insert(session, &self.inner.config)
    }
}
