use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use rust_wing_core::{
    AcceptedSession, ClientId, Cluster, ClusterConfig, ClusterEnvelope, ClusterTarget,
    ConnectionPolicy, ConnectionType, DisconnectCause, FrameKind, Identity, MemoryPresenceStore,
    NodeId, NodeLease, NodePublisher, OutboundFrame, PresenceStore, Result, Route, RouteClaim,
    RouteRefresh, RuntimeStatus, RustWing, RustWingConfig, RustWingError, SessionEvent, SessionId,
    UserId,
};

// Default single-client policy replaces only the same client 默认单客户端策略仅替换同一客户端
#[tokio::test]
async fn default_single_client_policy_replaces_previous_session() {
    // Build the default single-client manager 构建默认单客户端管理器
    let wing = RustWing::new(RustWingConfig::default());

    // Accept two sessions for the same default client 依次接收同一默认客户端的两个会话
    let first = wing
        .accept(Identity::new("default", "alice"))
        .await
        .unwrap();
    let first_id = first.session.id().clone();
    let second = wing
        .accept(Identity::new("default", "alice"))
        .await
        .unwrap();

    // Confirm the first session was replaced 确认首个会话已被替换
    assert!(first.session.is_closed());
    assert_ne!(first_id, *second.session.id());
    assert_eq!(wing.connection_count().unwrap(), 1);
}

// Default helpers use the default connection system 默认快捷方法使用默认连接体系
#[tokio::test]
async fn default_connection_helpers_route_through_default_type() {
    let wing = RustWing::new(
        RustWingConfig::default().with_default_connection_policy(ConnectionPolicy::MultiSession),
    );
    let accepted = wing.accept_user("alice").await.unwrap();
    let explicit = wing.accept(Identity::new("admin", "alice")).await.unwrap();

    let report = wing
        .send_to_user("alice", OutboundFrame::text("hello default"))
        .await
        .unwrap();
    let default_sessions = wing.list_user_sessions(&UserId::from("alice")).unwrap();
    let admin_sessions = wing
        .list_user_sessions_in(&ConnectionType::from("admin"), &UserId::from("alice"))
        .unwrap();

    assert_eq!(
        accepted.session.connection_type(),
        &ConnectionType::default()
    );
    assert_eq!(
        explicit.session.connection_type(),
        &ConnectionType::from("admin")
    );
    assert_eq!(report.local_sessions, 1);
    assert_eq!(default_sessions.len(), 1);
    assert_eq!(admin_sessions.len(), 1);
}

// Local session listing can be scoped by connection system 本地会话列表可以按连接体系筛选
#[tokio::test]
async fn list_sessions_can_filter_by_connection_type() {
    let wing = RustWing::new(
        RustWingConfig::default().with_default_connection_policy(ConnectionPolicy::MultiSession),
    );

    let _default_alice = wing.accept_user("alice").await.unwrap();
    let _default_bob = wing.accept_user("bob").await.unwrap();
    let _admin = wing.accept(Identity::new("admin", "root")).await.unwrap();

    let all_sessions = wing.list_sessions().unwrap();
    let default_sessions = wing.list_sessions_in(&ConnectionType::default()).unwrap();
    let admin_sessions = wing
        .list_sessions_in(&ConnectionType::from("admin"))
        .unwrap();

    assert_eq!(all_sessions.len(), 3);
    assert_eq!(default_sessions.len(), 2);
    assert_eq!(admin_sessions.len(), 1);
    assert!(
        admin_sessions
            .iter()
            .all(|session| session.connection_type == ConnectionType::from("admin"))
    );
}

// Single-user policy replaces sessions across different clients 单用户策略会跨不同客户端替换会话
#[tokio::test]
async fn single_user_policy_replaces_different_clients() {
    let wing = RustWing::new(
        RustWingConfig::default().with_default_connection_policy(ConnectionPolicy::UniqueUser),
    );

    let first = wing
        .accept(Identity::new("default", "alice").with_client("phone"))
        .await
        .unwrap();
    let second = wing
        .accept(Identity::new("default", "alice").with_client("browser"))
        .await
        .unwrap();

    assert!(first.session.is_closed());
    assert!(!second.session.is_closed());
    assert_eq!(wing.connection_count().unwrap(), 1);
}

// Single-client policy keeps different clients but replaces the same client 单客户端策略保留不同客户端但替换同一客户端
#[tokio::test]
async fn single_client_policy_replaces_only_matching_client() {
    let wing = RustWing::new(RustWingConfig::default());

    let phone = wing
        .accept(Identity::new("default", "alice").with_client("phone"))
        .await
        .unwrap();
    let browser = wing
        .accept(Identity::new("default", "alice").with_client("browser"))
        .await
        .unwrap();
    let newer_phone = wing
        .accept(Identity::new("default", "alice").with_client("phone"))
        .await
        .unwrap();

    assert!(phone.session.is_closed());
    assert!(!browser.session.is_closed());
    assert!(!newer_phone.session.is_closed());
    assert_eq!(wing.connection_count().unwrap(), 2);
}

// Multi policy keeps repeated sessions for the same client 多连接策略会保留同一客户端的重复会话
#[tokio::test]
async fn multi_policy_keeps_same_client_sessions() {
    let wing = RustWing::new(
        RustWingConfig::default().with_default_connection_policy(ConnectionPolicy::MultiSession),
    );

    let _first = wing
        .accept(Identity::new("default", "alice").with_client("phone"))
        .await
        .unwrap();
    let _second = wing
        .accept(Identity::new("default", "alice").with_client("phone"))
        .await
        .unwrap();

    assert_eq!(wing.connection_count().unwrap(), 2);
}

// Connection systems can use independent coexistence policies 连接体系可以使用独立的共存策略
#[tokio::test]
async fn connection_type_policy_overrides_are_isolated() {
    let wing = RustWing::new(
        RustWingConfig::default().with_connection_policy("game", ConnectionPolicy::MultiSession),
    );

    let game_first = wing
        .accept(Identity::new("game", "alice").with_client("phone"))
        .await
        .unwrap();
    let game_second = wing
        .accept(Identity::new("game", "alice").with_client("phone"))
        .await
        .unwrap();
    let user_first = wing
        .accept(Identity::new("user", "alice").with_client("phone"))
        .await
        .unwrap();
    let user_second = wing
        .accept(Identity::new("user", "alice").with_client("phone"))
        .await
        .unwrap();

    assert!(!game_first.session.is_closed());
    assert!(!game_second.session.is_closed());
    assert!(user_first.session.is_closed());
    assert!(!user_second.session.is_closed());
    assert_eq!(
        wing.list_user_sessions_in(&ConnectionType::from("game"), &UserId::from("alice"))
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        wing.list_user_sessions_in(&ConnectionType::from("user"), &UserId::from("alice"))
            .unwrap()
            .len(),
        1
    );
}

// Cluster configuration defaults to standalone mode 集群配置默认使用单机模式
#[test]
fn cluster_config_defaults_to_standalone_mode() {
    // Read the default cluster configuration 读取默认集群配置
    let config = ClusterConfig::default();

    // Confirm distributed routing is opt-in 确认分布式路由需要显式启用
    assert!(!config.enabled);
    assert_eq!(config.route_ttl, Duration::from_secs(90));
    assert_eq!(config.node_lease_ttl, Duration::from_secs(30));
}

// Node id can be configured with a builder helper 节点标识可以通过构建辅助方法配置
#[tokio::test]
async fn node_id_builder_sets_session_owner() {
    let wing = RustWing::new(RustWingConfig::default().with_node_id("ws-1"));
    let accepted = wing.accept_user("alice").await.unwrap();

    assert_eq!(wing.config().node_id, NodeId::from("ws-1"));
    assert_eq!(accepted.session.node_id(), &NodeId::from("ws-1"));
    assert!(accepted.session.id().as_str().starts_with("ws-1-"));
    assert_eq!(accepted.session.id().as_str().len(), "ws-1-".len() + 32);
}

// Config-driven construction requires adapter-provided cluster dependencies 配置驱动构造要求适配器提供集群依赖
#[tokio::test]
async fn from_config_rejects_enabled_cluster_without_adapters() {
    // Enable clustering without injecting route or message adapters 启用集群但不注入路由或消息适配器
    let config = RustWingConfig {
        cluster: ClusterConfig {
            enabled: true,
            ..ClusterConfig::default()
        },
        ..RustWingConfig::default()
    };

    // Confirm core does not guess infrastructure backends 确认 core 不自行猜测基础设施后端
    let result = RustWing::from_config(config).await;
    assert!(matches!(
        result,
        Err(RustWingError::InvalidConfig(message))
            if message.contains("adapter-provided cluster dependencies")
    ));
}

// Checked constructors reject outbound capacities that would panic on admission 校验式构造会拒绝导致接入时 panic 的出站容量
#[tokio::test]
async fn checked_constructors_reject_oversized_write_queue() {
    for capacity in [tokio::sync::Semaphore::MAX_PERMITS + 1, usize::MAX] {
        let config = RustWingConfig::default().with_write_queue_capacity(capacity);
        for result in [
            RustWing::from_config(config.clone()).await,
            RustWing::with_cluster_checked(config, None).await,
        ] {
            assert!(matches!(
                result,
                Err(RustWingError::InvalidConfig(message))
                    if message.contains("write_queue_capacity")
            ));
        }
    }
}

// Checked constructors reject event capacities before creating the broadcast channel 校验式构造会在创建广播通道前拒绝过大的事件容量
#[tokio::test]
async fn checked_constructors_reject_oversized_event_channel() {
    for capacity in [usize::MAX / 2 + 1, usize::MAX] {
        let config = RustWingConfig::default().with_session_event_capacity(capacity);
        for result in [
            RustWing::from_config(config.clone()).await,
            RustWing::with_cluster_checked(config, None).await,
        ] {
            assert!(matches!(
                result,
                Err(RustWingError::InvalidConfig(message))
                    if message.contains("session_event_capacity")
            ));
        }
    }
}

// Checked construction requires dependencies for an enabled cluster 校验式构造要求启用的集群具备依赖
#[tokio::test]
async fn checked_cluster_rejects_missing_dependencies() {
    let config = RustWingConfig {
        cluster: ClusterConfig {
            enabled: true,
            ..ClusterConfig::default()
        },
        ..RustWingConfig::default()
    };

    let result = RustWing::with_cluster_checked(config, None).await;

    assert!(matches!(
        result,
        Err(RustWingError::InvalidConfig(message))
            if message.contains("cluster.enabled requires cluster dependencies")
    ));
}

// Reject unsupported executors before acquiring resources 在获取资源前拒绝不支持的执行器
#[test]
fn checked_cluster_startup_requires_tokio_before_writing_lease() {
    let presence = SharedPresenceStore::default();
    presence
        .block_after_node_registration
        .store(true, Ordering::Release);
    let mut startup = std::pin::pin!(RustWing::with_cluster_checked(
        RustWingConfig::default().with_cluster_enabled(true),
        Some(Cluster::new(presence, RecordingPublisher::default())),
    ));
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(matches!(
        std::future::Future::poll(startup.as_mut(), &mut context),
        std::task::Poll::Ready(Err(RustWingError::InvalidConfig(message)))
            if message.contains("Tokio runtime")
    ));
}

// Checked cluster construction rejects duplicate live node ids 校验式集群构造会拒绝重复的活跃节点标识
#[tokio::test]
async fn checked_cluster_rejects_duplicate_node_id() {
    let presence = SharedPresenceStore::default();
    let first_cluster = Cluster::new(presence.clone(), RecordingPublisher::default());
    let second_cluster = Cluster::new(presence, RecordingPublisher::default());
    let config = RustWingConfig {
        node_id: NodeId::from("node-a"),
        cluster: ClusterConfig {
            enabled: true,
            ..ClusterConfig::default()
        },
        ..RustWingConfig::default()
    };

    let _first = RustWing::with_cluster_checked(config.clone(), Some(first_cluster))
        .await
        .unwrap();
    let second = RustWing::with_cluster_checked(config, Some(second_cluster)).await;

    assert!(matches!(
        second,
        Err(RustWingError::InvalidConfig(message)) if message.contains("node_id 'node-a' is already active")
    ));
}

// Generated node ids receive the same duplicate lease protection 自动生成的节点标识同样受重复租约保护
#[tokio::test]
async fn checked_cluster_rejects_duplicate_generated_node_id() {
    let presence = SharedPresenceStore::default();
    let first_cluster = Cluster::new(presence.clone(), RecordingPublisher::default());
    let second_cluster = Cluster::new(presence, RecordingPublisher::default());
    let mut config = RustWingConfig::default();
    config.cluster.enabled = true;
    let node_id = config.node_id.clone();

    let _first = RustWing::with_cluster_checked(config.clone(), Some(first_cluster))
        .await
        .unwrap();
    let second = RustWing::with_cluster_checked(config, Some(second_cluster)).await;

    assert!(matches!(
        second,
        Err(RustWingError::InvalidConfig(message))
            if message.contains(&format!("node_id '{}' is already active", node_id.as_str()))
    ));
}

// Checked cluster construction keeps node leases refreshed 校验式集群构造会持续刷新节点租约
#[tokio::test]
async fn checked_cluster_refreshes_node_lease() {
    let presence = SharedPresenceStore::default();
    let first_cluster = Cluster::new(presence.clone(), RecordingPublisher::default());
    let second_cluster = Cluster::new(presence, RecordingPublisher::default());
    let config = RustWingConfig {
        node_id: NodeId::from("node-a"),
        cluster: ClusterConfig {
            enabled: true,
            node_lease_ttl: Duration::from_millis(300),
            ..ClusterConfig::default()
        },
        ..RustWingConfig::default()
    };

    let _first = RustWing::with_cluster_checked(config.clone(), Some(first_cluster))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(1200)).await;
    let second = RustWing::with_cluster_checked(config, Some(second_cluster)).await;

    assert!(matches!(
        second,
        Err(RustWingError::InvalidConfig(message)) if message.contains("node_id 'node-a' is already active")
    ));
}

// Shutdown unregisters sessions and releases the node lease 关闭会注销会话并释放节点租约
#[tokio::test]
async fn shutdown_releases_sessions_and_node_lease() {
    let presence = SharedPresenceStore::default();
    let first_cluster = Cluster::new(presence.clone(), RecordingPublisher::default());
    let second_cluster = Cluster::new(presence, RecordingPublisher::default());
    let config = RustWingConfig {
        node_id: NodeId::from("node-a"),
        cluster: ClusterConfig {
            enabled: true,
            ..ClusterConfig::default()
        },
        ..RustWingConfig::default()
    };

    let first = RustWing::with_cluster_checked(config.clone(), Some(first_cluster))
        .await
        .unwrap();
    let accepted = first.accept_user("alice").await.unwrap();

    let closed = first.shutdown().await.unwrap();
    let second = RustWing::with_cluster_checked(config, Some(second_cluster)).await;

    assert_eq!(closed, 1);
    assert!(accepted.session.is_closed());
    assert_eq!(first.connection_count().unwrap(), 0);
    assert!(second.is_ok());
}

// Shutdown is shared by clones and prevents accepting new sessions 关闭状态由克隆句柄共享并阻止接收新会话
#[tokio::test]
async fn shutdown_invalidates_cloned_manager_handles() {
    let wing = RustWing::new(RustWingConfig::default());
    let cloned = wing.clone();
    let accepted = wing.accept_user("alice").await.unwrap();

    assert_eq!(wing.runtime_status(), RuntimeStatus::Running);
    assert!(wing.is_ready());
    assert_eq!(wing.shutdown().await.unwrap(), 1);
    assert_eq!(cloned.shutdown().await.unwrap(), 0);

    assert!(accepted.session.is_closed());
    assert_eq!(cloned.runtime_status(), RuntimeStatus::Stopped);
    assert!(!cloned.is_ready());
    assert!(!cloned.health().maintenance_running);
    assert!(matches!(
        cloned.accept_user("bob").await,
        Err(RustWingError::RuntimeNotReady(status)) if status == "Stopped"
    ));
}

// Lifecycle subscribers receive one connected and one typed disconnected event 生命周期订阅者会收到连接和类型化断开事件
#[tokio::test]
async fn lifecycle_events_report_connected_and_disconnected_once() {
    let wing = RustWing::new(RustWingConfig::default().with_session_event_capacity(8));
    let mut events = wing.subscribe_session_events();
    let accepted = wing.accept_user("alice").await.unwrap();

    let connected = events.recv().await.unwrap();
    assert!(matches!(
        connected,
        SessionEvent::Connected { session }
            if session.id.as_str() == accepted.session.id().as_str() && !session.closed
    ));

    assert!(
        wing.unregister_with_cause(
            &accepted.session,
            DisconnectCause::ServerRequested {
                reason: "logout".into(),
            },
        )
        .await
        .unwrap()
    );
    assert!(
        !wing
            .unregister_with_cause(&accepted.session, DisconnectCause::RuntimeShutdown)
            .await
            .unwrap()
    );

    let disconnected = events.recv().await.unwrap();
    assert!(matches!(
        disconnected,
        SessionEvent::Disconnected { session, cause }
            if session.closed
                && session.id.as_str() == accepted.session.id().as_str()
                && cause
                    == (DisconnectCause::ServerRequested {
                        reason: "logout".into(),
                    })
    ));
    assert!(matches!(
        events.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
}

// Session replacement emits a replacement cause before the new connection event 会话替换会先发出替换原因再发出新连接事件
#[tokio::test]
async fn lifecycle_events_report_replacement() {
    let wing = RustWing::new(RustWingConfig::default().with_session_event_capacity(8));
    let mut events = wing.subscribe_session_events();
    let first = wing.accept_user("alice").await.unwrap();
    let _ = events.recv().await.unwrap();

    let _second = wing.accept_user("alice").await.unwrap();
    let replaced = events.recv().await.unwrap();
    assert!(matches!(
        replaced,
        SessionEvent::Disconnected { session, cause }
            if session.id.as_str() == first.session.id().as_str()
                && cause == DisconnectCause::Replaced
    ));
    assert!(matches!(
        events.recv().await.unwrap(),
        SessionEvent::Connected { .. }
    ));
}

// Slow lifecycle subscribers observe bounded-channel lag instead of blocking acceptance 慢生命周期订阅者会观察到有界通道丢失而不会阻塞接收
#[tokio::test]
async fn lifecycle_event_channel_reports_lag() {
    let wing = RustWing::new(RustWingConfig::default().with_session_event_capacity(1));
    let mut events = wing.subscribe_session_events();
    let _first = wing.accept_user("alice").await.unwrap();
    let _second = wing.accept_user("bob").await.unwrap();

    assert!(matches!(
        events.recv().await,
        Err(tokio::sync::broadcast::error::RecvError::Lagged(_))
    ));
}

// A full outbound queue terminates the session and removes its distributed route 出站队列满会终止会话并移除分布式路由
#[tokio::test]
async fn outbound_queue_full_cleans_session_and_presence() {
    let presence = SharedPresenceStore::default();
    let wing = RustWing::with_cluster_checked(
        RustWingConfig {
            node_id: NodeId::from("node-a"),
            write_queue_capacity: 1,
            cluster: ClusterConfig {
                enabled: true,
                ..ClusterConfig::default()
            },
            ..RustWingConfig::default()
        },
        Some(Cluster::new(
            presence.clone(),
            RecordingPublisher::default(),
        )),
    )
    .await
    .unwrap();
    let mut events = wing.subscribe_session_events();
    let accepted = wing.accept_user("alice").await.unwrap();
    let session_id = accepted.session.id().clone();
    let close_signal = accepted.session.subscribe_close();
    let _ = events.recv().await.unwrap();

    let first = wing
        .send_to_session(&session_id, OutboundFrame::text("first"))
        .await
        .unwrap();
    let rejected = wing
        .send_to_session(&session_id, OutboundFrame::text("second"))
        .await
        .unwrap();

    assert_eq!(first.local_sessions, 1);
    assert_eq!(rejected.local_sessions, 0);
    assert!(accepted.session.is_closed());
    assert_eq!(wing.connection_count().unwrap(), 0);
    assert!(
        presence
            .locate_session(&session_id)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        close_signal.borrow().as_deref(),
        Some(b"outbound queue full".as_slice())
    );
    assert!(matches!(
        events.recv().await.unwrap(),
        SessionEvent::Disconnected { cause, .. }
            if cause == DisconnectCause::OutboundQueueFull
    ));
}

// Synchronous local close schedules distributed Presence cleanup 同步本地关闭会安排分布式 Presence 清理
#[tokio::test]
async fn synchronous_local_close_cleans_presence() {
    let presence = SharedPresenceStore::default();
    let wing = RustWing::with_cluster_checked(
        RustWingConfig {
            node_id: NodeId::from("node-a"),
            cluster: ClusterConfig {
                enabled: true,
                ..ClusterConfig::default()
            },
            ..RustWingConfig::default()
        },
        Some(Cluster::new(
            presence.clone(),
            RecordingPublisher::default(),
        )),
    )
    .await
    .unwrap();
    let accepted = wing.accept_user("alice").await.unwrap();
    let session_id = accepted.session.id().clone();

    let removed = wing
        .send_local(
            &ConnectionType::default(),
            &UserId::from("alice"),
            OutboundFrame::close("local close"),
        )
        .unwrap();

    assert_eq!(removed, 1);
    assert!(accepted.session.is_closed());
    assert_eq!(wing.connection_count().unwrap(), 0);
    tokio::time::timeout(Duration::from_millis(200), async {
        loop {
            if presence
                .locate_session(&session_id)
                .await
                .unwrap()
                .is_none()
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

// A dropped outbound receiver terminates the session exactly once 出站接收端被丢弃时会且只会终止一次会话
#[tokio::test]
async fn closed_outbound_receiver_terminates_session_once() {
    let wing = RustWing::new(RustWingConfig::default());
    let mut events = wing.subscribe_session_events();
    let accepted = wing.accept_user("alice").await.unwrap();
    let session = accepted.session.clone();
    let session_id = session.id().clone();
    let _ = events.recv().await.unwrap();
    drop(accepted.outbound);

    let report = wing
        .send_to_session(&session_id, OutboundFrame::text("message"))
        .await
        .unwrap();

    assert_eq!(report.local_sessions, 0);
    assert!(session.is_closed());
    assert_eq!(wing.connection_count().unwrap(), 0);
    assert!(matches!(
        events.recv().await.unwrap(),
        SessionEvent::Disconnected { cause, .. }
            if cause == DisconnectCause::OutboundReceiverClosed
    ));
    assert!(matches!(
        events.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
}

// Lease refresh failures degrade the runtime and successful refresh restores it 租约刷新失败会降级运行时且成功刷新会恢复
#[tokio::test]
async fn node_lease_health_tracks_refresh_failures_and_recovery() {
    let presence = SharedPresenceStore::default();
    let cluster = Cluster::new(presence.clone(), RecordingPublisher::default());
    let config = RustWingConfig {
        node_id: NodeId::from("node-a"),
        cluster: ClusterConfig {
            enabled: true,
            node_lease_ttl: Duration::from_millis(300),
            ..ClusterConfig::default()
        },
        ..RustWingConfig::default()
    };
    let wing = RustWing::with_cluster_checked(config, Some(cluster))
        .await
        .unwrap();

    presence
        .fail_node_registration
        .store(true, Ordering::Release);
    assert_eq!(
        wait_for_runtime_status(&wing, RuntimeStatus::Degraded, Duration::from_millis(500)).await,
        RuntimeStatus::Degraded
    );
    let degraded = wing.health();
    assert!(!degraded.node_lease_healthy);
    assert!(degraded.last_error.is_some());

    presence
        .fail_node_registration
        .store(false, Ordering::Release);
    assert_eq!(
        wait_for_runtime_status(&wing, RuntimeStatus::Running, Duration::from_millis(500)).await,
        RuntimeStatus::Running
    );
    let recovered = wing.health();
    assert!(recovered.node_lease_healthy);
    assert!(recovered.last_error.is_none());

    wing.shutdown().await.unwrap();
}

// Hung renewals degrade admission, recover, and remain interruptible by shutdown 挂起的续期会降级接入、允许恢复并可被关闭打断
#[tokio::test]
async fn stalled_node_lease_degrades_recovers_and_stops() {
    let presence = SharedPresenceStore::default();
    let wing = RustWing::with_cluster_checked(
        RustWingConfig::default()
            .with_cluster_enabled(true)
            .with_cluster_node_lease_ttl(Duration::from_millis(300))
            .with_maintenance_enabled(false),
        Some(Cluster::new(
            presence.clone(),
            RecordingPublisher::default(),
        )),
    )
    .await
    .unwrap();
    presence
        .block_node_registration
        .store(true, Ordering::Release);
    tokio::time::timeout(
        Duration::from_secs(1),
        presence.node_registration_started.notified(),
    )
    .await
    .unwrap();
    assert_eq!(
        wait_for_runtime_status(&wing, RuntimeStatus::Degraded, Duration::from_millis(500)).await,
        RuntimeStatus::Degraded
    );
    assert!(wing.health().last_error.unwrap().contains("timed out"));
    assert!(matches!(
        wing.accept_user("alice").await,
        Err(RustWingError::RuntimeNotReady(_))
    ));
    presence
        .block_node_registration
        .store(false, Ordering::Release);
    assert_eq!(
        wait_for_runtime_status(&wing, RuntimeStatus::Running, Duration::from_millis(500)).await,
        RuntimeStatus::Running
    );
    assert!(wing.health().last_error.is_none());
    let accepted = wing.accept_user("alice").await.unwrap();
    // Discard a coalesced notification from a previous timed-out retry 丢弃之前超时重试可能合并留下的通知
    let _ = tokio::time::timeout(
        Duration::ZERO,
        presence.node_registration_started.notified(),
    )
    .await;
    presence
        .block_node_registration
        .store(true, Ordering::Release);
    tokio::time::timeout(
        Duration::from_secs(1),
        presence.node_registration_started.notified(),
    )
    .await
    .unwrap();
    wing.shutdown_with_timeout(Duration::from_millis(80))
        .await
        .unwrap();
    assert!(accepted.session.is_closed());
    assert_eq!(wing.runtime_status(), RuntimeStatus::Stopped);
}

// Cancelling startup after a committed lease write removes its exact ownership 启动在租约写入后取消时删除其精确归属
#[tokio::test]
async fn cancelled_cluster_startup_releases_committed_lease() {
    let presence = SharedPresenceStore::default();
    presence
        .block_after_node_registration
        .store(true, Ordering::Release);
    let starting_presence = presence.clone();
    let starting = tokio::spawn(async move {
        RustWing::with_cluster_checked(
            RustWingConfig::default()
                .with_node_id("starting-node")
                .with_cluster_enabled(true),
            Some(Cluster::new(
                starting_presence,
                RecordingPublisher::default(),
            )),
        )
        .await
    });
    tokio::time::timeout(
        Duration::from_secs(1),
        presence.node_registration_started.notified(),
    )
    .await
    .unwrap();
    starting.abort();
    assert!(matches!(starting.await, Err(error) if error.is_cancelled()));
    tokio::time::timeout(
        Duration::from_millis(500),
        presence.node_unregistered.notified(),
    )
    .await
    .unwrap();
    assert_eq!(
        presence
            .inner
            .register_node(
                &NodeId::from("starting-node"),
                "new-instance",
                Duration::from_secs(30)
            )
            .await
            .unwrap(),
        NodeLease::Acquired
    );
}

// Unacknowledged initial writes time out and roll back before returning 首次写入未确认时在返回前超时并回滚
#[tokio::test]
async fn stalled_cluster_startup_times_out_and_releases_lease() {
    let presence = SharedPresenceStore::default();
    presence
        .block_after_node_registration
        .store(true, Ordering::Release);
    let result = tokio::time::timeout(
        Duration::from_millis(500),
        RustWing::with_cluster_checked(
            RustWingConfig::default()
                .with_node_id("starting-node")
                .with_cluster_enabled(true)
                .with_cluster_node_lease_ttl(Duration::from_millis(300)),
            Some(Cluster::new(
                presence.clone(),
                RecordingPublisher::default(),
            )),
        ),
    )
    .await;
    assert!(matches!(
        result,
        Ok(Err(RustWingError::Timeout("node lease registration")))
    ));
    assert_eq!(
        presence
            .inner
            .register_node(
                &NodeId::from("starting-node"),
                "new-instance",
                Duration::from_secs(1)
            )
            .await
            .unwrap(),
        NodeLease::Acquired
    );
}

// Both startup and cleanup failures remain diagnosable 启动和清理同时失败时均可诊断
#[tokio::test]
async fn cluster_startup_preserves_rollback_error() {
    let presence = SharedPresenceStore::default();
    presence
        .fail_node_registration
        .store(true, Ordering::Release);
    presence
        .fail_node_unregistration
        .store(true, Ordering::Release);
    let result = RustWing::with_cluster_checked(
        RustWingConfig::default().with_cluster_enabled(true),
        Some(Cluster::new(presence, RecordingPublisher::default())),
    )
    .await;
    let error = match result {
        Err(error) => error.to_string(),
        Ok(_) => panic!("startup should fail"),
    };
    assert!(error.contains("test node lease refresh failed"));
    assert!(error.contains("test node lease removal failed"));
}

// Cluster unique-client policy displaces matching remote sessions 集群单客户端策略会替换匹配的远端会话
#[tokio::test]
async fn cluster_unique_client_accept_closes_matching_remote_session() {
    let presence = SharedPresenceStore::default();
    presence
        .register_node(
            &NodeId::from("node-b"),
            "instance-node-b",
            Duration::from_secs(60),
        )
        .await
        .unwrap();
    presence
        .register(
            Route {
                connection_type: ConnectionType::from("default"),
                user_id: UserId::from("alice"),
                client_id: Some("phone".into()),
                session_id: "remote-phone".into(),
                node_id: NodeId::from("node-b"),
            },
            Duration::from_secs(60),
        )
        .await
        .unwrap();
    presence
        .register(
            Route {
                connection_type: ConnectionType::from("default"),
                user_id: UserId::from("alice"),
                client_id: Some("browser".into()),
                session_id: "remote-browser".into(),
                node_id: NodeId::from("node-b"),
            },
            Duration::from_secs(60),
        )
        .await
        .unwrap();

    let publisher = RecordingPublisher::default();
    let published = publisher.published.clone();
    let cluster = Cluster::new(presence.clone(), publisher);
    let wing = RustWing::with_cluster_checked(
        RustWingConfig {
            node_id: NodeId::from("node-a"),
            cluster: ClusterConfig {
                enabled: true,
                ..ClusterConfig::default()
            },
            ..RustWingConfig::default()
        },
        Some(cluster),
    )
    .await
    .unwrap();

    let accepted = wing
        .accept(Identity::new("default", "alice").with_client("phone"))
        .await
        .unwrap();

    let published = published.lock().unwrap();
    assert!(!accepted.session.is_closed());
    assert_eq!(published.len(), 1);
    assert_eq!(published[0].0, NodeId::from("node-b"));
    assert_eq!(published[0].1.frame_kind, FrameKind::Close);
    assert_eq!(
        published[0].1.target,
        ClusterTarget::Session {
            session_id: "remote-phone".into()
        }
    );
    assert!(
        presence
            .locate_session(&SessionId::from("remote-phone"))
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        presence
            .locate_session(&SessionId::from("remote-browser"))
            .await
            .unwrap()
            .is_some()
    );
}

// Cluster unique-user policy displaces all remote user sessions 集群单用户策略会替换用户的全部远端会话
#[tokio::test]
async fn cluster_unique_user_accept_closes_all_remote_user_sessions() {
    let presence = SharedPresenceStore::default();
    presence
        .register_node(
            &NodeId::from("node-b"),
            "instance-node-b",
            Duration::from_secs(60),
        )
        .await
        .unwrap();
    for (client_id, session_id) in [("phone", "remote-phone"), ("browser", "remote-browser")] {
        presence
            .register(
                Route {
                    connection_type: ConnectionType::from("default"),
                    user_id: UserId::from("alice"),
                    client_id: Some(client_id.into()),
                    session_id: session_id.into(),
                    node_id: NodeId::from("node-b"),
                },
                Duration::from_secs(60),
            )
            .await
            .unwrap();
    }

    let publisher = RecordingPublisher::default();
    let published = publisher.published.clone();
    let cluster = Cluster::new(presence.clone(), publisher);
    let wing = RustWing::with_cluster_checked(
        RustWingConfig {
            node_id: NodeId::from("node-a"),
            default_connection_policy: ConnectionPolicy::UniqueUser,
            cluster: ClusterConfig {
                enabled: true,
                ..ClusterConfig::default()
            },
            ..RustWingConfig::default()
        },
        Some(cluster),
    )
    .await
    .unwrap();

    let _accepted = wing
        .accept(Identity::new("default", "alice").with_client("tablet"))
        .await
        .unwrap();

    let published = published.lock().unwrap();
    let mut closed_sessions = published
        .iter()
        .filter_map(|entry| match &entry.1.target {
            ClusterTarget::Session { session_id } => Some(session_id.clone()),
            _ => None,
        })
        .collect::<Vec<_>>();
    closed_sessions.sort();
    assert_eq!(
        closed_sessions,
        vec![
            SessionId::from("remote-browser"),
            SessionId::from("remote-phone")
        ]
    );
    assert!(
        presence
            .locate(&ConnectionType::from("default"), &UserId::from("alice"))
            .await
            .unwrap()
            .iter()
            .all(|route| route.node_id == NodeId::from("node-a"))
    );
}

// Cluster multi-session policy keeps matching remote sessions 集群多会话策略会保留匹配的远端会话
#[tokio::test]
async fn cluster_multi_session_accept_keeps_remote_session() {
    let presence = SharedPresenceStore::default();
    presence
        .register_node(
            &NodeId::from("node-b"),
            "instance-node-b",
            Duration::from_secs(60),
        )
        .await
        .unwrap();
    presence
        .register(
            Route {
                connection_type: ConnectionType::from("default"),
                user_id: UserId::from("alice"),
                client_id: Some("phone".into()),
                session_id: "remote-phone".into(),
                node_id: NodeId::from("node-b"),
            },
            Duration::from_secs(60),
        )
        .await
        .unwrap();

    let publisher = RecordingPublisher::default();
    let published = publisher.published.clone();
    let cluster = Cluster::new(presence.clone(), publisher);
    let wing = RustWing::with_cluster_checked(
        RustWingConfig {
            node_id: NodeId::from("node-a"),
            default_connection_policy: ConnectionPolicy::MultiSession,
            cluster: ClusterConfig {
                enabled: true,
                ..ClusterConfig::default()
            },
            ..RustWingConfig::default()
        },
        Some(cluster),
    )
    .await
    .unwrap();

    let _accepted = wing
        .accept(Identity::new("default", "alice").with_client("phone"))
        .await
        .unwrap();

    assert!(published.lock().unwrap().is_empty());
    assert!(
        presence
            .locate_session(&SessionId::from("remote-phone"))
            .await
            .unwrap()
            .is_some()
    );
}

// Cluster close envelopes mark the target local session closed 集群关闭信封会标记目标本地会话为关闭
#[tokio::test]
async fn cluster_close_envelope_marks_session_closed() {
    let wing = RustWing::new(RustWingConfig::default());
    let mut events = wing.subscribe_session_events();
    let mut accepted = wing.accept_user("alice").await.unwrap();
    let _ = events.recv().await.unwrap();
    let envelope = ClusterEnvelope::new_for_session(
        accepted.session.id().clone(),
        OutboundFrame::close("replaced by a newer connection"),
    )
    .with_disconnect_cause(DisconnectCause::Replaced);

    let delivered = wing.handle_cluster_envelope_async(envelope).await.unwrap();
    let close_frame = accepted.outbound.recv().await.unwrap();

    assert_eq!(delivered, 1);
    assert!(accepted.session.is_closed());
    assert_eq!(close_frame.kind, FrameKind::Close);
    assert_eq!(wing.connection_count().unwrap(), 0);
    assert!(matches!(
        events.recv().await.unwrap(),
        SessionEvent::Disconnected { cause, .. } if cause == DisconnectCause::Replaced
    ));
}

// Disconnecting a default-system user removes only that user's sessions 断开默认连接体系用户只移除该用户的会话
#[tokio::test]
async fn disconnect_user_removes_default_user_sessions() {
    let wing = RustWing::new(
        RustWingConfig::default().with_default_connection_policy(ConnectionPolicy::MultiSession),
    );
    let first = wing.accept_user("alice").await.unwrap();
    let second = wing.accept_client("alice", "phone").await.unwrap();
    let other = wing.accept_user("bob").await.unwrap();

    let report = wing.disconnect_user("alice", "signed out").await.unwrap();

    assert_eq!(report.local_sessions, 2);
    assert_eq!(report.remote_nodes, 0);
    assert!(first.session.is_closed());
    assert!(second.session.is_closed());
    assert!(!other.session.is_closed());
    assert_eq!(wing.connection_count().unwrap(), 1);
    assert_eq!(
        wing.stats_snapshot()
            .unwrap()
            .disconnected_local_sessions_total,
        2
    );
}

// Disconnecting a default-system client removes only the matching client slot 断开默认连接体系客户端只移除匹配的客户端槽位
#[tokio::test]
async fn disconnect_client_removes_default_client_sessions() {
    let wing = RustWing::new(
        RustWingConfig::default().with_default_connection_policy(ConnectionPolicy::MultiSession),
    );
    let phone = wing.accept_client("alice", "phone").await.unwrap();
    let browser = wing.accept_client("alice", "browser").await.unwrap();

    let report = wing
        .disconnect_client("alice", Some("phone"), "client replaced")
        .await
        .unwrap();

    assert_eq!(report.local_sessions, 1);
    assert!(phone.session.is_closed());
    assert!(!browser.session.is_closed());
    assert_eq!(wing.connection_count().unwrap(), 1);
}

// Disconnecting one exact local session leaves other sessions online 断开一条精确本地会话会保留其他会话在线
#[tokio::test]
async fn disconnect_session_removes_exact_local_session() {
    let wing = RustWing::new(
        RustWingConfig::default().with_default_connection_policy(ConnectionPolicy::MultiSession),
    );
    let first = wing.accept_user("alice").await.unwrap();
    let second = wing.accept_client("alice", "phone").await.unwrap();

    let report = wing
        .disconnect_session(first.session.id(), "session revoked")
        .await
        .unwrap();

    assert_eq!(report.local_sessions, 1);
    assert_eq!(report.remote_nodes, 0);
    assert!(first.session.is_closed());
    assert!(!second.session.is_closed());
    assert_eq!(wing.connection_count().unwrap(), 1);
}

// Sending a close frame to a session uses disconnect semantics 发送关闭帧到会话会使用断开语义
#[tokio::test]
async fn send_to_session_close_removes_exact_local_session() {
    let wing = RustWing::new(
        RustWingConfig::default().with_default_connection_policy(ConnectionPolicy::MultiSession),
    );
    let first = wing.accept_user("alice").await.unwrap();
    let second = wing.accept_client("alice", "phone").await.unwrap();

    let report = wing
        .send_to_session(first.session.id(), OutboundFrame::close("close frame"))
        .await
        .unwrap();

    assert_eq!(report.local_sessions, 1);
    assert!(first.session.is_closed());
    assert!(!second.session.is_closed());
    assert_eq!(wing.connection_count().unwrap(), 1);
}

// Broadcasting a close frame disconnects the targeted connection system 广播关闭帧会断开目标连接体系
#[tokio::test]
async fn broadcast_close_disconnects_default_connection_system() {
    let wing = RustWing::new(
        RustWingConfig::default().with_default_connection_policy(ConnectionPolicy::MultiSession),
    );
    let default_a = wing.accept_user("alice").await.unwrap();
    let default_b = wing.accept_user("bob").await.unwrap();
    let admin = wing.accept(Identity::new("admin", "root")).await.unwrap();

    let report = wing
        .broadcast(OutboundFrame::close("system shutdown"))
        .await
        .unwrap();

    assert_eq!(report.local_sessions, 2);
    assert!(default_a.session.is_closed());
    assert!(default_b.session.is_closed());
    assert!(!admin.session.is_closed());
    assert_eq!(wing.connection_count().unwrap(), 1);
}

// Broadcasting a global close frame disconnects every local session 广播全局关闭帧会断开全部本地会话
#[tokio::test]
async fn broadcast_all_close_disconnects_all_local_sessions() {
    let wing = RustWing::new(
        RustWingConfig::default().with_default_connection_policy(ConnectionPolicy::MultiSession),
    );
    let first = wing.accept_user("alice").await.unwrap();
    let second = wing.accept(Identity::new("admin", "root")).await.unwrap();

    let report = wing
        .broadcast_all(OutboundFrame::close("node shutdown"))
        .await
        .unwrap();

    assert_eq!(report.local_sessions, 2);
    assert!(first.session.is_closed());
    assert!(second.session.is_closed());
    assert_eq!(wing.connection_count().unwrap(), 0);
}

// Atomic claims enforce every connection policy and prevent stale refreshes 原子仲裁会执行全部连接策略并阻止旧路由续期
#[tokio::test]
async fn memory_presence_claim_enforces_policies_and_rejects_stale_touch() {
    let presence = MemoryPresenceStore::new();
    for node_id in ["node-a", "node-b", "node-c", "node-d"] {
        register_test_node(&presence, node_id).await;
    }
    let route = |session_id: &str, client_id: Option<&str>, node_id: &str| Route {
        connection_type: ConnectionType::from("default"),
        user_id: UserId::from("alice"),
        client_id: client_id.map(ClientId::from),
        session_id: SessionId::from(session_id),
        node_id: NodeId::from(node_id),
    };
    let first = route("session-a", Some("phone"), "node-a");
    let second = route("session-b", Some("browser"), "node-b");
    let replacement = route("session-c", Some("phone"), "node-c");

    presence
        .claim(
            first.clone(),
            ConnectionPolicy::UniqueClient,
            Duration::from_secs(60),
        )
        .await
        .unwrap();
    presence
        .claim(
            second.clone(),
            ConnectionPolicy::UniqueClient,
            Duration::from_secs(60),
        )
        .await
        .unwrap();
    let claim = presence
        .claim(
            replacement.clone(),
            ConnectionPolicy::UniqueClient,
            Duration::from_secs(60),
        )
        .await
        .unwrap();
    assert_eq!(claim.displaced, vec![first.clone()]);
    assert_eq!(
        presence
            .touch(
                &first.connection_type,
                &first.user_id,
                &first.session_id,
                Duration::from_secs(60),
            )
            .await
            .unwrap(),
        RouteRefresh::Lost
    );
    assert_eq!(
        presence
            .locate(&first.connection_type, &first.user_id)
            .await
            .unwrap()
            .len(),
        2
    );

    let additional = route("session-d", None, "node-d");
    let claim = presence
        .claim(
            additional.clone(),
            ConnectionPolicy::MultiSession,
            Duration::from_secs(60),
        )
        .await
        .unwrap();
    assert!(claim.displaced.is_empty());

    let exclusive = route("session-e", None, "node-a");
    let claim = presence
        .claim(
            exclusive.clone(),
            ConnectionPolicy::UniqueUser,
            Duration::from_secs(60),
        )
        .await
        .unwrap();
    assert_eq!(claim.displaced.len(), 3);
    assert_eq!(
        presence
            .locate(&exclusive.connection_type, &exclusive.user_id)
            .await
            .unwrap(),
        vec![exclusive.clone()]
    );
    assert_eq!(
        presence
            .touch(
                &exclusive.connection_type,
                &exclusive.user_id,
                &exclusive.session_id,
                Duration::from_secs(60),
            )
            .await
            .unwrap(),
        RouteRefresh::Refreshed
    );
}

// Concurrent unique-user claims leave exactly one route owner 并发单用户仲裁最终只保留一个路由所有者
#[tokio::test]
async fn concurrent_memory_presence_unique_user_claims_leave_one_owner() {
    let presence = Arc::new(MemoryPresenceStore::new());
    let barrier = Arc::new(tokio::sync::Barrier::new(16));
    let mut routes = Vec::new();
    let mut tasks = Vec::new();
    for index in 0..16 {
        let node_id = format!("node-{index}");
        register_test_node(&presence, &node_id).await;
        let route = Route {
            connection_type: ConnectionType::from("default"),
            user_id: UserId::from("alice"),
            client_id: Some(ClientId::from(format!("client-{index}"))),
            session_id: SessionId::from(format!("session-{index}")),
            node_id: NodeId::from(node_id),
        };
        routes.push(route.clone());
        let presence = presence.clone();
        let barrier = barrier.clone();
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            presence
                .claim(route, ConnectionPolicy::UniqueUser, Duration::from_secs(60))
                .await
                .unwrap();
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }

    let remaining = presence
        .locate(&ConnectionType::from("default"), &UserId::from("alice"))
        .await
        .unwrap();
    assert_eq!(remaining.len(), 1);
    let mut refreshed = 0;
    for route in routes {
        refreshed += usize::from(
            presence
                .touch(
                    &route.connection_type,
                    &route.user_id,
                    &route.session_id,
                    Duration::from_secs(60),
                )
                .await
                .unwrap()
                == RouteRefresh::Refreshed,
        );
    }
    assert_eq!(refreshed, 1);
}

// A displaced manager session closes when its next refresh observes lost ownership 被替换节点的会话会在续期发现所有权丢失时关闭
#[tokio::test]
async fn distributed_unique_user_loser_closes_on_presence_refresh() {
    let presence = SharedPresenceStore::default();
    let first_wing = RustWing::with_cluster_checked(
        RustWingConfig {
            node_id: NodeId::from("node-a"),
            default_connection_policy: ConnectionPolicy::UniqueUser,
            cluster: ClusterConfig {
                enabled: true,
                ..ClusterConfig::default()
            },
            ..RustWingConfig::default()
        },
        Some(Cluster::new(
            presence.clone(),
            RecordingPublisher::default(),
        )),
    )
    .await
    .unwrap();
    let second_wing = RustWing::with_cluster_checked(
        RustWingConfig {
            node_id: NodeId::from("node-b"),
            default_connection_policy: ConnectionPolicy::UniqueUser,
            cluster: ClusterConfig {
                enabled: true,
                ..ClusterConfig::default()
            },
            ..RustWingConfig::default()
        },
        Some(Cluster::new(
            presence.clone(),
            RecordingPublisher::default(),
        )),
    )
    .await
    .unwrap();

    let (first, second) = tokio::join!(
        first_wing.accept(Identity::new("default", "alice")),
        second_wing.accept(Identity::new("default", "alice")),
    );
    let first = first.unwrap();
    let second = second.unwrap();
    let routes = presence
        .locate(&ConnectionType::from("default"), &UserId::from("alice"))
        .await
        .unwrap();
    assert_eq!(routes.len(), 1);

    let (winner, winner_wing, loser, loser_wing) = if routes[0].session_id == *first.session.id() {
        (&first.session, &first_wing, &second.session, &second_wing)
    } else {
        (&second.session, &second_wing, &first.session, &first_wing)
    };
    winner_wing.touch(winner).await.unwrap();
    loser_wing.touch(loser).await.unwrap();

    assert!(!winner.is_closed());
    assert!(loser.is_closed());
    assert!(loser_wing.get_session(loser.id()).unwrap().is_none());
    assert_eq!(
        presence
            .locate(&ConnectionType::from("default"), &UserId::from("alice"))
            .await
            .unwrap()
            .len(),
        1
    );
}

// Remote session disconnect publishes a close envelope and removes the route 远端会话断开会发布关闭信封并移除路由
#[tokio::test]
async fn disconnect_session_publishes_to_remote_owner() {
    let presence = SharedPresenceStore::default();
    presence
        .register_node(
            &NodeId::from("node-b"),
            "instance-node-b",
            Duration::from_secs(60),
        )
        .await
        .unwrap();
    presence
        .register(
            Route {
                connection_type: ConnectionType::from("default"),
                user_id: UserId::from("alice"),
                client_id: None,
                session_id: "remote-session".into(),
                node_id: NodeId::from("node-b"),
            },
            Duration::from_secs(60),
        )
        .await
        .unwrap();
    let publisher = RecordingPublisher::default();
    let published = publisher.published.clone();
    let wing = RustWing::with_cluster_checked(
        RustWingConfig {
            node_id: NodeId::from("node-a"),
            cluster: ClusterConfig {
                enabled: true,
                ..ClusterConfig::default()
            },
            ..RustWingConfig::default()
        },
        Some(Cluster::new(presence.clone(), publisher)),
    )
    .await
    .unwrap();

    let report = wing
        .disconnect_session(&SessionId::from("remote-session"), "kicked")
        .await
        .unwrap();

    let published = published.lock().unwrap();
    assert_eq!(report.local_sessions, 0);
    assert_eq!(report.remote_nodes, 1);
    assert_eq!(
        wing.stats_snapshot()
            .unwrap()
            .disconnected_remote_nodes_total,
        1
    );
    assert_eq!(published.len(), 1);
    assert_eq!(published[0].0, NodeId::from("node-b"));
    assert_eq!(published[0].1.frame_kind, FrameKind::Close);
    assert_eq!(
        published[0].1.disconnect_cause,
        Some(DisconnectCause::ServerRequested {
            reason: "kicked".into(),
        })
    );
    assert!(
        presence
            .locate_session(&SessionId::from("remote-session"))
            .await
            .unwrap()
            .is_none()
    );
}

// Multi-connection mode preserves every session 多连接模式会保留全部会话
#[tokio::test]
async fn multi_connection_policy_keeps_all_sessions() {
    // Enable multi-connection behavior 启用多连接行为
    let config =
        RustWingConfig::default().with_default_connection_policy(ConnectionPolicy::MultiSession);
    let wing = RustWing::new(config);

    // Accept two sessions for the same user 接收同一用户的两个会话
    let _first = wing
        .accept(Identity::new("default", "alice"))
        .await
        .unwrap();
    let _second = wing
        .accept(Identity::new("default", "alice").with_client("phone"))
        .await
        .unwrap();

    // Verify both sessions remain registered 验证两个会话都仍被注册
    assert_eq!(wing.connection_count().unwrap(), 2);
    assert_eq!(
        wing.list_user_sessions(&UserId::from("alice"))
            .unwrap()
            .len(),
        2
    );
}

// Concurrent accepts keep registry indexes consistent 并发接入会保持注册表索引一致
#[tokio::test]
async fn concurrent_accepts_keep_registry_consistent() {
    // Enable multi-connection behavior so every task owns a distinct session 启用多连接行为以保留每个任务的独立会话
    let wing = RustWing::new(
        RustWingConfig::default().with_default_connection_policy(ConnectionPolicy::MultiSession),
    );

    // Accept many users concurrently to exercise the sharded registry 并发接入多个用户以验证分片注册表
    let mut tasks = Vec::new();
    for index in 0..64 {
        let wing = wing.clone();
        tasks.push(tokio::spawn(async move {
            let user_id = format!("user-{index}");
            wing.accept(Identity::new("default", user_id))
                .await
                .unwrap();
        }));
    }

    // Wait for all accepts before reading registry snapshots 读取注册表快照前等待全部接入完成
    for task in tasks {
        task.await.unwrap();
    }

    // Confirm both primary and reverse indexes are populated 确认主索引和反向索引都已填充
    assert_eq!(wing.connection_count().unwrap(), 64);
    assert_eq!(
        wing.list_user_sessions(&UserId::from("user-7"))
            .unwrap()
            .len(),
        1
    );
}

// Concurrent unique-user accepts retain exactly one session 同一用户并发唯一用户接入最终仅保留一条会话
#[tokio::test]
async fn concurrent_unique_user_accepts_retain_one_session() {
    let wing = RustWing::new(
        RustWingConfig::default().with_default_connection_policy(ConnectionPolicy::UniqueUser),
    );
    let identities = (0..32)
        .map(|_| Identity::default_connection("alice"))
        .collect();

    let accepted = accept_identities_concurrently(wing.clone(), identities).await;
    let sessions = wing.list_user_sessions(&UserId::from("alice")).unwrap();

    assert_eq!(wing.connection_count().unwrap(), 1);
    assert_eq!(sessions.len(), 1);
    assert_eq!(
        accepted
            .iter()
            .filter(|accepted| !accepted.session.is_closed())
            .count(),
        1
    );
}

// Concurrent unique-client accepts retain one session per client 同一用户并发唯一客户端接入最终每个客户端保留一条会话
#[tokio::test]
async fn concurrent_unique_client_accepts_retain_one_session_per_client() {
    let wing = RustWing::new(
        RustWingConfig::default().with_default_connection_policy(ConnectionPolicy::UniqueClient),
    );
    let identities = (0..32)
        .map(|index| {
            Identity::default_connection("alice").with_client(if index % 2 == 0 {
                "phone"
            } else {
                "browser"
            })
        })
        .collect();

    let accepted = accept_identities_concurrently(wing.clone(), identities).await;
    let sessions = wing.list_user_sessions(&UserId::from("alice")).unwrap();

    assert_eq!(wing.connection_count().unwrap(), 2);
    assert_eq!(sessions.len(), 2);
    assert_eq!(
        sessions
            .iter()
            .filter(|session| session.client_id.as_ref().map(ClientId::as_str) == Some("phone"))
            .count(),
        1
    );
    assert_eq!(
        sessions
            .iter()
            .filter(|session| session.client_id.as_ref().map(ClientId::as_str) == Some("browser"))
            .count(),
        1
    );
    assert_eq!(
        accepted
            .iter()
            .filter(|accepted| !accepted.session.is_closed())
            .count(),
        2
    );
}

// Concurrent multi-session accepts retain every session 同一用户并发多会话接入会保留全部会话
#[tokio::test]
async fn concurrent_multi_session_accepts_retain_every_session() {
    let wing = RustWing::new(
        RustWingConfig::default().with_default_connection_policy(ConnectionPolicy::MultiSession),
    );
    let identities = (0..32)
        .map(|_| Identity::default_connection("alice"))
        .collect();

    let accepted = accept_identities_concurrently(wing.clone(), identities).await;

    assert_eq!(wing.connection_count().unwrap(), 32);
    assert_eq!(
        wing.list_user_sessions(&UserId::from("alice"))
            .unwrap()
            .len(),
        32
    );
    assert!(
        accepted
            .iter()
            .all(|accepted| !accepted.session.is_closed())
    );
}

// Concurrent accepts and unregisters preserve primary and reverse indexes 同一用户并发接入与注销会保持主索引和反向索引一致
#[tokio::test]
async fn concurrent_accepts_and_unregisters_keep_user_indexes_consistent() {
    let wing = RustWing::new(
        RustWingConfig::default().with_default_connection_policy(ConnectionPolicy::MultiSession),
    );
    let initial = accept_identities_concurrently(
        wing.clone(),
        (0..32)
            .map(|_| Identity::default_connection("alice"))
            .collect(),
    )
    .await;
    let barrier = Arc::new(tokio::sync::Barrier::new(33));
    let mut unregister_tasks = Vec::new();
    let mut accept_tasks = Vec::new();

    for accepted in initial.iter().take(16) {
        let wing = wing.clone();
        let session = accepted.session.clone();
        let barrier = barrier.clone();
        unregister_tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            wing.unregister(&session).await.unwrap();
        }));
    }
    for _ in 0..16 {
        let wing = wing.clone();
        let barrier = barrier.clone();
        accept_tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            wing.accept_user("alice").await.unwrap()
        }));
    }
    barrier.wait().await;
    for task in unregister_tasks {
        task.await.unwrap();
    }
    let mut newly_accepted = Vec::new();
    for task in accept_tasks {
        newly_accepted.push(task.await.unwrap());
    }

    let sessions = wing.list_user_sessions(&UserId::from("alice")).unwrap();
    let report = wing
        .send_to_user("alice", OutboundFrame::text("index check"))
        .await
        .unwrap();
    assert_eq!(wing.connection_count().unwrap(), 32);
    assert_eq!(sessions.len(), 32);
    assert_eq!(report.local_sessions, 32);
    assert_eq!(newly_accepted.len(), 16);
}

// Local sessions are preferred before cluster routing 集群路由前优先使用本地会话
#[tokio::test]
async fn send_to_user_prefers_local_session() {
    // Build a manager with one local session 构建包含一个本地会话的管理器
    let wing = RustWing::new(RustWingConfig::default());
    let accepted = wing
        .accept(Identity::new("default", "alice"))
        .await
        .unwrap();

    // Send one frame to the local user 向本地用户发送一帧
    let report = wing
        .send_to_user("alice", OutboundFrame::text("hello"))
        .await
        .unwrap();

    // Confirm the local delivery path was used 确认使用了本地投递路径
    assert_eq!(report.local_sessions, 1);
    assert_eq!(report.remote_nodes, 0);
    drop(accepted);
}

// Delivery report separates local sessions from remote nodes 投递报告会区分本地会话和远端节点
#[tokio::test]
async fn send_to_user_counts_local_sessions() {
    // Build a manager with one local session 构建包含一个本地会话的管理器
    let wing = RustWing::new(RustWingConfig::default());
    let accepted = wing
        .accept(Identity::new("default", "alice"))
        .await
        .unwrap();

    // Send one frame and inspect the structured report 发送一帧并检查结构化报告
    let report = wing
        .send_to_user("alice", OutboundFrame::text("hello"))
        .await
        .unwrap();

    // Confirm only the local session counter is incremented 确认只有本地会话计数增加
    assert_eq!(report.local_sessions, 1);
    assert_eq!(report.remote_nodes, 0);
    assert_eq!(report.delivered(), 1);
    drop(accepted);
}

// Runtime stats report local connections and enqueued frames 运行统计会报告本地连接与入队帧
#[tokio::test]
async fn stats_snapshot_reports_local_runtime_counts() {
    let wing = RustWing::new(
        RustWingConfig::default().with_default_connection_policy(ConnectionPolicy::MultiSession),
    );
    let node_id = wing.config().node_id.clone();
    let _first = wing.accept_user("alice").await.unwrap();
    let _second = wing.accept_user("alice").await.unwrap();
    let initial = wing.stats_snapshot().unwrap();
    assert_eq!(initial.node_id, node_id);
    assert_eq!(initial.local_connections, 2);
    assert_eq!(initial.local_users, 1);
    assert_eq!(initial.cluster_nodes, 0);
    assert_eq!(initial.cluster_routes, 0);
    assert_eq!(initial.outbound_frames_enqueued_total, 0);
    assert_eq!(initial.outbound_frames_failed_total, 0);

    wing.send_to_user("alice", OutboundFrame::text("tracked"))
        .await
        .unwrap();
    let snapshot = wing.stats_snapshot().unwrap();

    assert_eq!(snapshot.local_connections, 2);
    assert_eq!(snapshot.local_users, 1);
    assert_eq!(snapshot.outbound_frames_enqueued_total, 2);
    assert_eq!(snapshot.outbound_frames_failed_total, 0);
}

// Client-targeted sends reach only the matching client 客户端定向发送只会命中匹配客户端
#[tokio::test]
async fn cluster_status_lists_empty_without_cluster() {
    let wing = RustWing::new(RustWingConfig::default());

    assert!(wing.list_cluster_nodes().await.unwrap().is_empty());
    assert!(
        wing.list_cluster_routes(&ConnectionType::default())
            .await
            .unwrap()
            .is_empty()
    );
    assert!(wing.list_all_cluster_routes().await.unwrap().is_empty());
}

// Cluster status APIs list memory-backed nodes and routes 集群状态接口会列出内存后端中的节点和路由
#[tokio::test]
async fn cluster_status_lists_memory_nodes_and_routes() {
    let presence = SharedPresenceStore::default();
    let cluster = Cluster::new(presence, RecordingPublisher::default());
    let wing = RustWing::with_cluster_checked(
        RustWingConfig {
            node_id: NodeId::from("node-a"),
            default_connection_policy: ConnectionPolicy::MultiSession,
            cluster: ClusterConfig {
                enabled: true,
                ..ClusterConfig::default()
            },
            ..RustWingConfig::default()
        },
        Some(cluster),
    )
    .await
    .unwrap();

    let accepted = wing
        .accept(Identity::new("default", "alice").with_client("browser"))
        .await
        .unwrap();
    let nodes = wing.list_cluster_nodes().await.unwrap();
    let routes = wing
        .list_cluster_routes(&ConnectionType::default())
        .await
        .unwrap();
    let all_routes = wing.list_all_cluster_routes().await.unwrap();
    let snapshot = wing.stats_snapshot().unwrap();

    assert_eq!(nodes, vec![NodeId::from("node-a")]);
    assert_eq!(routes.len(), 1);
    assert_eq!(routes[0].session_id, *accepted.session.id());
    assert_eq!(routes[0].client_id, Some("browser".into()));
    assert_eq!(all_routes, routes);
    assert_eq!(snapshot.cluster_nodes, 1);
    assert_eq!(snapshot.cluster_routes, 1);
}

// Cluster status skips expired memory routes 集群状态会跳过已过期的内存路由
#[tokio::test]
async fn cluster_status_omits_expired_routes() {
    let presence = SharedPresenceStore::default();
    let cluster = Cluster::new(presence, RecordingPublisher::default());
    let wing = RustWing::with_cluster_checked(
        RustWingConfig {
            node_id: NodeId::from("node-a"),
            heartbeat_interval: Duration::from_millis(5),
            heartbeat_timeout: Duration::from_millis(10),
            cluster: ClusterConfig {
                enabled: true,
                route_ttl: Duration::from_millis(20),
                ..ClusterConfig::default()
            },
            ..RustWingConfig::default()
        },
        Some(cluster),
    )
    .await
    .unwrap();

    let accepted = wing.accept_user("alice").await.unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;

    assert!(wing.list_all_cluster_routes().await.unwrap().is_empty());
    wing.touch(&accepted.session).await.unwrap();
    assert!(accepted.session.is_closed());
    assert!(wing.list_all_cluster_routes().await.unwrap().is_empty());
}

// Client-targeted sends reach only the matching client 客户端定向发送只会命中匹配客户端
#[tokio::test]
async fn send_to_client_counts_matching_local_sessions() {
    let wing = RustWing::new(
        RustWingConfig::default().with_default_connection_policy(ConnectionPolicy::MultiSession),
    );
    let _phone = wing
        .accept(Identity::new("default", "alice").with_client("phone"))
        .await
        .unwrap();
    let _browser = wing
        .accept(Identity::new("default", "alice").with_client("browser"))
        .await
        .unwrap();
    let _phone_tab = wing
        .accept(Identity::new("default", "alice").with_client("phone"))
        .await
        .unwrap();

    let report = wing
        .send_to_client("alice", Some("phone"), OutboundFrame::text("hello"))
        .await
        .unwrap();

    assert_eq!(report.local_sessions, 2);
    assert_eq!(report.remote_nodes, 0);
}

// Default client sends target sessions without a client id 默认客户端发送会命中没有客户端标识的会话
#[tokio::test]
async fn send_to_client_none_counts_default_client_sessions() {
    let wing = RustWing::new(
        RustWingConfig::default().with_default_connection_policy(ConnectionPolicy::MultiSession),
    );
    let _default = wing
        .accept(Identity::new("default", "alice"))
        .await
        .unwrap();
    let _phone = wing
        .accept(Identity::new("default", "alice").with_client("phone"))
        .await
        .unwrap();

    let report = wing
        .send_to_client::<&str>("alice", None, OutboundFrame::text("hello"))
        .await
        .unwrap();

    assert_eq!(report.local_sessions, 1);
    assert_eq!(report.remote_nodes, 0);
}

// Session-targeted sends reach exactly one local session 会话定向发送只会命中一个精确本地会话
#[tokio::test]
async fn send_to_session_counts_exact_local_session() {
    let wing = RustWing::new(
        RustWingConfig::default().with_default_connection_policy(ConnectionPolicy::MultiSession),
    );
    let first = wing
        .accept(Identity::new("default", "alice"))
        .await
        .unwrap();
    let _second = wing
        .accept(Identity::new("default", "alice"))
        .await
        .unwrap();

    let report = wing
        .send_to_session(first.session.id(), OutboundFrame::text("hello"))
        .await
        .unwrap();

    assert_eq!(report.local_sessions, 1);
    assert_eq!(report.remote_nodes, 0);
}

// Session-targeted sends can route to a remote node 会话定向发送可以路由到远端节点
#[tokio::test]
async fn send_to_session_publishes_to_remote_owner() {
    let presence = MemoryPresenceStore::new();
    register_test_node(&presence, "node-b").await;
    presence
        .register(
            Route {
                connection_type: ConnectionType::from("default"),
                user_id: UserId::from("alice"),
                client_id: None,
                session_id: "remote-session".into(),
                node_id: NodeId::from("node-b"),
            },
            std::time::Duration::from_secs(60),
        )
        .await
        .unwrap();

    let publisher = RecordingPublisher::default();
    let published = publisher.published.clone();
    let cluster = Cluster::new(presence, publisher);
    let wing = RustWing::with_cluster_checked(
        RustWingConfig {
            node_id: NodeId::from("node-a"),
            cluster: ClusterConfig {
                enabled: true,
                ..ClusterConfig::default()
            },
            ..RustWingConfig::default()
        },
        Some(cluster),
    )
    .await
    .unwrap();

    let report = wing
        .send_to_session(
            &SessionId::from("remote-session"),
            OutboundFrame::text("hello"),
        )
        .await
        .unwrap();

    let published = published.lock().unwrap();
    assert_eq!(report.local_sessions, 0);
    assert_eq!(report.remote_nodes, 1);
    assert_eq!(published.len(), 1);
    assert_eq!(published[0].0, NodeId::from("node-b"));
    assert_eq!(
        published[0].1.target,
        ClusterTarget::Session {
            session_id: SessionId::from("remote-session")
        }
    );
}

// One hung publisher cannot prevent the other destinations from completing 一个发布器挂起不能阻止其他目标完成
#[tokio::test]
async fn broadcast_times_out_stalled_node_and_continues() {
    let presence = MemoryPresenceStore::new();
    for (node, session) in [
        ("stalled", "remote-1"),
        ("healthy-1", "remote-2"),
        ("healthy-2", "remote-3"),
    ] {
        register_test_node(&presence, node).await;
        presence
            .register(
                Route {
                    node_id: node.into(),
                    session_id: session.into(),
                    connection_type: ConnectionType::default(),
                    user_id: "alice".into(),
                    client_id: None,
                },
                Duration::from_secs(60),
            )
            .await
            .unwrap();
    }
    let publisher = RecordingPublisher {
        stalled_node: Some("stalled".into()),
        ..Default::default()
    };
    let calls = publisher.published.clone();
    let wing = RustWing::with_cluster_checked(
        RustWingConfig::default()
            .with_cluster_enabled(true)
            .with_maintenance_enabled(false),
        Some(Cluster::new(presence, publisher)),
    )
    .await
    .unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(12),
        wing.broadcast_all(OutboundFrame::text("broadcast")),
    )
    .await;
    assert!(
        result.is_ok(),
        "one pending publisher stalled the whole broadcast"
    );
    let report = result.unwrap().unwrap();
    assert_eq!(report.remote_nodes, 2);
    assert_eq!(report.remote_failures, 1);
    assert_eq!(calls.lock().unwrap().len(), 3);
    let stats = wing.stats_snapshot().unwrap();
    assert_eq!(stats.cluster_publishes_success_total, 2);
    assert_eq!(stats.cluster_publishes_failed_total, 1);
    wing.shutdown().await.unwrap();
}

// A failed backend cleanup must not postpone the remaining sessions until a later tick 后端清理失败不得将剩余会话推迟到下一轮维护
#[tokio::test]
async fn maintenance_continues_after_one_cleanup_failure() {
    let presence = SharedPresenceStore::default();
    presence.remove_failures.store(3, Ordering::Release);
    let wing = RustWing::with_cluster_checked(
        RustWingConfig::default()
            .with_cluster_enabled(true)
            .with_heartbeat_interval(Duration::from_millis(5))
            .with_heartbeat_timeout(Duration::from_millis(10))
            .with_maintenance_probe_timeout(Duration::from_millis(10))
            .with_maintenance_interval(Duration::from_secs(2)),
        Some(Cluster::new(presence, RecordingPublisher::default())),
    )
    .await
    .unwrap();
    let mut first = wing.accept_user("first").await.unwrap();
    let mut second = wing.accept_user("second").await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        assert_eq!(first.outbound.recv().await.unwrap().kind, FrameKind::Ping);
        assert_eq!(second.outbound.recv().await.unwrap().kind, FrameKind::Ping);
    })
    .await
    .unwrap();
    let drained = tokio::time::timeout(Duration::from_secs(3), async {
        while wing.connection_count().unwrap() != 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    assert!(
        drained.is_ok(),
        "maintenance stopped at the first cleanup error"
    );
    assert!(first.session.is_closed());
    assert!(second.session.is_closed());
    assert_eq!(
        wing.stats_snapshot()
            .unwrap()
            .maintenance_sessions_reaped_total,
        2
    );
    let stats = wing.stats_snapshot().unwrap();
    assert_eq!(stats.maintenance_errors_total, 1);
    assert!(
        stats
            .maintenance_last_error
            .as_ref()
            .unwrap()
            .contains("session ")
    );
    assert_eq!(wing.pending_presence_cleanup_count(), 1);
    wing.retry_presence_cleanup().await.unwrap();
    assert_eq!(
        wing.stats_snapshot().unwrap().maintenance_last_error,
        stats.maintenance_last_error
    );
    wing.shutdown().await.unwrap();
}

// Shutdown interrupts stalled maintenance and drains its already-recorded cleanup 关闭会打断挂起的维护并清理其已记录的待删除路由
#[tokio::test]
async fn shutdown_interrupts_stalled_maintenance_cleanup() {
    let presence = SharedPresenceStore::default();
    presence.block_remove.store(true, Ordering::Release);
    let wing = RustWing::with_cluster_checked(
        RustWingConfig::default()
            .with_cluster_enabled(true)
            .with_heartbeat_interval(Duration::from_millis(5))
            .with_heartbeat_timeout(Duration::from_millis(10))
            .with_maintenance_probe_timeout(Duration::from_millis(10))
            .with_maintenance_interval(Duration::from_millis(20)),
        Some(Cluster::new(
            presence.clone(),
            RecordingPublisher::default(),
        )),
    )
    .await
    .unwrap();
    let accepted = wing.accept_user("alice").await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while presence.remove_calls.load(Ordering::Acquire) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        wing.stats_snapshot()
            .unwrap()
            .maintenance_sessions_reaped_total,
        1
    );
    assert_eq!(wing.pending_presence_cleanup_count(), 1);
    presence.block_remove.store(false, Ordering::Release);
    wing.shutdown_with_timeout(Duration::from_millis(100))
        .await
        .unwrap();
    assert!(accepted.session.is_closed());
    assert_eq!(wing.runtime_status(), RuntimeStatus::Stopped);
    assert_eq!(wing.pending_presence_cleanup_count(), 0);
}

// Remote routes publish to the owning node 远端路由会发布到归属节点
#[tokio::test]
async fn remote_route_publishes_to_target_node() {
    // Seed a remote route in presence storage 向在线状态存储写入远端路由
    let presence = MemoryPresenceStore::new();
    register_test_node(&presence, "node-b").await;
    presence
        .register(
            Route {
                connection_type: ConnectionType::from("default"),
                user_id: UserId::from("alice"),
                client_id: None,
                session_id: "remote-session".into(),
                node_id: NodeId::from("node-b"),
            },
            std::time::Duration::from_secs(60),
        )
        .await
        .unwrap();

    // Capture remote publish attempts 记录远端发布尝试
    let publisher = RecordingPublisher::default();
    let published = publisher.published.clone();
    let cluster = Cluster::new(presence, publisher);
    let config = RustWingConfig {
        node_id: NodeId::from("node-a"),
        cluster: ClusterConfig {
            enabled: true,
            ..ClusterConfig::default()
        },
        ..RustWingConfig::default()
    };
    let wing = RustWing::with_cluster_checked(config, Some(cluster))
        .await
        .unwrap();

    // Send a frame that must leave the current node 发送一帧必须离开当前节点的消息
    let report = wing
        .send_to_user("alice", OutboundFrame::text("hello"))
        .await
        .unwrap();

    // Verify publication targeted the remote owner 验证发布目标为远端归属节点
    let published = published.lock().unwrap();
    assert_eq!(report.local_sessions, 0);
    assert_eq!(report.remote_nodes, 1);
    assert_eq!(published.len(), 1);
    assert_eq!(published[0].0, NodeId::from("node-b"));
    assert_eq!(
        published[0].1.target,
        ClusterTarget::User {
            connection_type: ConnectionType::from("default"),
            user_id: UserId::from("alice")
        }
    );
}

// Client-targeted remote routes publish only matching clients 客户端定向远端路由只发布到匹配客户端
#[tokio::test]
async fn send_to_client_publishes_only_matching_remote_client() {
    // Seed remote client routes for the same user 写入同一用户的远端客户端路由
    let presence = MemoryPresenceStore::new();
    register_test_node(&presence, "node-b").await;
    register_test_node(&presence, "node-c").await;
    for (session_id, client_id, node_id) in [
        ("remote-phone", "phone", "node-b"),
        ("remote-browser", "browser", "node-c"),
    ] {
        presence
            .register(
                Route {
                    connection_type: ConnectionType::from("default"),
                    user_id: UserId::from("alice"),
                    client_id: Some(client_id.into()),
                    session_id: session_id.into(),
                    node_id: NodeId::from(node_id),
                },
                std::time::Duration::from_secs(60),
            )
            .await
            .unwrap();
    }

    // Capture the targeted cluster publish 记录定向集群发布
    let publisher = RecordingPublisher::default();
    let published = publisher.published.clone();
    let cluster = Cluster::new(presence, publisher);
    let wing = RustWing::with_cluster_checked(
        RustWingConfig {
            node_id: NodeId::from("node-a"),
            cluster: ClusterConfig {
                enabled: true,
                ..ClusterConfig::default()
            },
            ..RustWingConfig::default()
        },
        Some(cluster),
    )
    .await
    .unwrap();

    let report = wing
        .send_to_client("alice", Some("phone"), OutboundFrame::text("hello"))
        .await
        .unwrap();

    let published = published.lock().unwrap();
    assert_eq!(report.local_sessions, 0);
    assert_eq!(report.remote_nodes, 1);
    assert_eq!(published.len(), 1);
    assert_eq!(published[0].0, NodeId::from("node-b"));
    assert_eq!(
        published[0].1.target,
        ClusterTarget::Client {
            connection_type: ConnectionType::from("default"),
            user_id: UserId::from("alice"),
            client_id: Some("phone".into())
        }
    );
}

// Broadcast publishes only to remote nodes in the connection system 广播只会向连接体系内的远端节点发布
#[tokio::test]
async fn broadcast_publishes_to_remote_nodes() {
    let presence = MemoryPresenceStore::new();
    register_test_node(&presence, "node-b").await;
    register_test_node(&presence, "node-c").await;
    register_test_node(&presence, "node-d").await;
    for (connection_type, user_id, session_id, node_id) in [
        ("default", "alice", "remote-a", "node-b"),
        ("default", "bob", "remote-b", "node-c"),
        ("admin", "root", "remote-c", "node-d"),
    ] {
        presence
            .register(
                Route {
                    connection_type: ConnectionType::from(connection_type),
                    user_id: UserId::from(user_id),
                    client_id: None,
                    session_id: session_id.into(),
                    node_id: NodeId::from(node_id),
                },
                std::time::Duration::from_secs(60),
            )
            .await
            .unwrap();
    }

    let publisher = RecordingPublisher::default();
    let published = publisher.published.clone();
    let cluster = Cluster::new(presence, publisher);
    let wing = RustWing::with_cluster_checked(
        RustWingConfig {
            node_id: NodeId::from("node-a"),
            default_connection_policy: ConnectionPolicy::MultiSession,
            cluster: ClusterConfig {
                enabled: true,
                ..ClusterConfig::default()
            },
            ..RustWingConfig::default()
        },
        Some(cluster),
    )
    .await
    .unwrap();
    let _local_default = wing
        .accept(Identity::new("default", "local"))
        .await
        .unwrap();
    let _local_admin = wing.accept(Identity::new("admin", "root")).await.unwrap();

    let report = wing.broadcast(OutboundFrame::text("notice")).await.unwrap();

    let published = published.lock().unwrap();
    assert_eq!(report.local_sessions, 1);
    assert_eq!(report.remote_nodes, 2);
    assert_eq!(published.len(), 2);
    assert!(
        published
            .iter()
            .all(|entry| entry.0 != NodeId::from("node-d"))
    );
    assert!(published.iter().all(|entry| {
        entry.1.target
            == ClusterTarget::Broadcast {
                connection_type: ConnectionType::from("default"),
            }
    }));
}

// Global broadcast publishes to all remote route-owning nodes 全局广播会发布到所有拥有路由的远端节点
#[tokio::test]
async fn broadcast_all_publishes_to_remote_nodes() {
    let presence = MemoryPresenceStore::new();
    register_test_node(&presence, "node-b").await;
    register_test_node(&presence, "node-c").await;
    for (session_id, node_id) in [("remote-a", "node-b"), ("remote-b", "node-c")] {
        presence
            .register(
                Route {
                    connection_type: ConnectionType::from("default"),
                    user_id: UserId::from(session_id),
                    client_id: None,
                    session_id: session_id.into(),
                    node_id: NodeId::from(node_id),
                },
                std::time::Duration::from_secs(60),
            )
            .await
            .unwrap();
    }

    let publisher = RecordingPublisher::default();
    let published = publisher.published.clone();
    let cluster = Cluster::new(presence, publisher);
    let wing = RustWing::with_cluster_checked(
        RustWingConfig {
            node_id: NodeId::from("node-a"),
            cluster: ClusterConfig {
                enabled: true,
                ..ClusterConfig::default()
            },
            ..RustWingConfig::default()
        },
        Some(cluster),
    )
    .await
    .unwrap();
    let _default = wing
        .accept(Identity::new("default", "alice"))
        .await
        .unwrap();
    let _admin = wing.accept(Identity::new("admin", "root")).await.unwrap();

    let report = wing
        .broadcast_all(OutboundFrame::text("notice"))
        .await
        .unwrap();

    let published = published.lock().unwrap();
    assert_eq!(report.local_sessions, 2);
    assert_eq!(report.remote_nodes, 2);
    assert_eq!(published.len(), 2);
    assert!(
        published
            .iter()
            .all(|entry| entry.1.target == ClusterTarget::BroadcastAll)
    );
}

// User sends count local sessions and remote nodes 用户发送会同时统计本地会话和远端节点
#[tokio::test]
async fn send_to_user_counts_local_sessions_and_remote_nodes() {
    let presence = MemoryPresenceStore::new();
    register_test_node(&presence, "node-b").await;
    presence
        .register(
            Route {
                connection_type: ConnectionType::from("default"),
                user_id: UserId::from("alice"),
                client_id: Some("phone".into()),
                session_id: "remote-session".into(),
                node_id: NodeId::from("node-b"),
            },
            std::time::Duration::from_secs(60),
        )
        .await
        .unwrap();

    let publisher = RecordingPublisher::default();
    let published = publisher.published.clone();
    let cluster = Cluster::new(presence, publisher);
    let wing = RustWing::with_cluster_checked(
        RustWingConfig {
            node_id: NodeId::from("node-a"),
            default_connection_policy: ConnectionPolicy::MultiSession,
            cluster: ClusterConfig {
                enabled: true,
                ..ClusterConfig::default()
            },
            ..RustWingConfig::default()
        },
        Some(cluster),
    )
    .await
    .unwrap();
    let _local = wing
        .accept(Identity::new("default", "alice"))
        .await
        .unwrap();

    let report = wing
        .send_to_user("alice", OutboundFrame::text("hello"))
        .await
        .unwrap();

    assert_eq!(report.local_sessions, 1);
    assert_eq!(report.remote_nodes, 1);
    assert_eq!(report.delivered(), 2);
    assert_eq!(published.lock().unwrap().len(), 1);
}

// Multi-route presence fans out across remote nodes 多路由在线状态会向多个远端节点扇出
#[tokio::test]
async fn remote_routes_publish_once_per_node() {
    // Seed multiple remote routes, including two sessions on one node 写入多条远端路由，其中同一节点含两个会话
    let presence = MemoryPresenceStore::new();
    register_test_node(&presence, "node-b").await;
    register_test_node(&presence, "node-c").await;
    for (session_id, node_id) in [
        ("remote-session-a", "node-b"),
        ("remote-session-b", "node-b"),
        ("remote-session-c", "node-c"),
    ] {
        presence
            .register(
                Route {
                    connection_type: ConnectionType::from("default"),
                    user_id: UserId::from("alice"),
                    client_id: None,
                    session_id: session_id.into(),
                    node_id: NodeId::from(node_id),
                },
                std::time::Duration::from_secs(60),
            )
            .await
            .unwrap();
    }

    // Capture every cross-node publish 记录每次跨节点发布
    let publisher = RecordingPublisher::default();
    let published = publisher.published.clone();
    let cluster = Cluster::new(presence, publisher);
    let config = RustWingConfig {
        node_id: NodeId::from("node-a"),
        cluster: ClusterConfig {
            enabled: true,
            ..ClusterConfig::default()
        },
        ..RustWingConfig::default()
    };
    let wing = RustWing::with_cluster_checked(config, Some(cluster))
        .await
        .unwrap();

    // Send one user message through the cluster 向集群发送一条用户消息
    let report = wing
        .send_to_user("alice", OutboundFrame::text("hello"))
        .await
        .unwrap();

    // Verify each remote node receives one publish 验证每个远端节点只收到一次发布
    let published = published.lock().unwrap();
    let mut nodes = published
        .iter()
        .map(|entry| entry.0.clone())
        .collect::<Vec<_>>();
    nodes.sort();
    assert_eq!(report.local_sessions, 0);
    assert_eq!(report.remote_nodes, 2);
    assert_eq!(nodes, vec![NodeId::from("node-b"), NodeId::from("node-c")]);
}

// Delivery report counts remote publish targets separately 投递报告会单独统计远程发布目标
#[tokio::test]
async fn send_to_user_counts_remote_nodes() {
    // Seed routes on two remote nodes 写入两个远端节点上的路由
    let presence = MemoryPresenceStore::new();
    register_test_node(&presence, "node-b").await;
    register_test_node(&presence, "node-c").await;
    for (session_id, node_id) in [
        ("remote-session-a", "node-b"),
        ("remote-session-b", "node-c"),
    ] {
        presence
            .register(
                Route {
                    connection_type: ConnectionType::from("default"),
                    user_id: UserId::from("alice"),
                    client_id: None,
                    session_id: session_id.into(),
                    node_id: NodeId::from(node_id),
                },
                std::time::Duration::from_secs(60),
            )
            .await
            .unwrap();
    }

    // Build a clustered manager without a local session 构建没有本地会话的集群管理器
    let publisher = RecordingPublisher::default();
    let published = publisher.published.clone();
    let cluster = Cluster::new(presence, publisher);
    let wing = RustWing::with_cluster_checked(
        RustWingConfig {
            node_id: NodeId::from("node-a"),
            cluster: ClusterConfig {
                enabled: true,
                ..ClusterConfig::default()
            },
            ..RustWingConfig::default()
        },
        Some(cluster),
    )
    .await
    .unwrap();

    // Send one frame and inspect remote routing counts 发送一帧并检查远程路由计数
    let report = wing
        .send_to_user("alice", OutboundFrame::text("hello"))
        .await
        .unwrap();

    // Confirm the report counts nodes, not remote sessions 确认报告统计的是节点而不是远端会话
    assert_eq!(report.local_sessions, 0);
    assert_eq!(report.remote_nodes, 2);
    assert_eq!(report.delivered(), 2);
    assert_eq!(published.lock().unwrap().len(), 2);
}

// Failed presence claim rolls back the accepted session 在线状态仲裁失败会回滚已接收的会话
#[tokio::test]
async fn accept_rolls_back_when_presence_claim_fails() {
    // Build a clustered manager whose presence store rejects claims 构建在线状态仲裁会失败的集群管理器
    let cluster = Cluster::new(FailingPresenceStore, RecordingPublisher::default());
    let wing = RustWing::with_cluster_checked(
        RustWingConfig {
            cluster: ClusterConfig {
                enabled: true,
                ..ClusterConfig::default()
            },
            ..RustWingConfig::default()
        },
        Some(cluster),
    )
    .await
    .unwrap();

    // Accepting the session must surface the claim error 接收会话必须返回仲裁错误
    let result = wing.accept(Identity::new("default", "alice")).await;

    // Confirm the failed accept did not leave a local session behind 确认失败的接收不会留下本地会话
    assert!(matches!(result, Err(RustWingError::Cluster(message)) if message == "claim failed"));
    assert_eq!(wing.connection_count().unwrap(), 0);
    assert!(
        wing.list_user_sessions(&UserId::from("alice"))
            .unwrap()
            .is_empty()
    );
}

// Heartbeats update timestamps and return negotiated timings 心跳会更新时间戳并返回协商参数
#[tokio::test]
async fn heartbeat_updates_session_state() {
    // Build a manager with custom heartbeat settings 构建带自定义心跳设置的管理器
    let config = RustWingConfig {
        heartbeat_interval: std::time::Duration::from_secs(5),
        heartbeat_timeout: std::time::Duration::from_secs(20),
        ..RustWingConfig::default()
    };
    let wing = RustWing::new(config);
    let accepted = wing
        .accept(Identity::new("default", "alice"))
        .await
        .unwrap();

    // Record one heartbeat carrying a client timestamp 记录一次带客户端时间戳的心跳
    let ack = wing
        .handle_heartbeat(&accepted.session, Some(123))
        .await
        .unwrap();
    let snapshot = accepted.session.snapshot();

    // Confirm both state and acknowledgement fields were updated 确认状态和确认字段都已更新
    assert_eq!(snapshot.client_heartbeat_time, 123);
    assert!(snapshot.last_heartbeat_time > 0);
    assert_eq!(ack.client_heartbeat_time, 123);
    assert_eq!(ack.last_heartbeat_time, snapshot.last_heartbeat_time);
    assert_eq!(ack.heartbeat_interval_ms, 5_000);
    assert_eq!(ack.heartbeat_timeout_ms, 20_000);
}

// Inactive sessions can be reaped by the manager 管理器可以回收不活跃会话
#[tokio::test]
async fn inactive_sessions_are_reaped() {
    // Use a short timeout so the test can cross the inactivity boundary 使用较短超时以便测试跨过不活跃边界
    let config = RustWingConfig {
        heartbeat_timeout: std::time::Duration::from_millis(10),
        ..RustWingConfig::default()
    };
    let wing = RustWing::new(config);
    let accepted = wing
        .accept(Identity::new("default", "alice"))
        .await
        .unwrap();

    // Wait long enough for the session to become inactive 等待足够时间让会话变为不活跃
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    let removed = wing.reap_inactive_sessions().await.unwrap();

    // Confirm the stale session was removed and closed 确认过期会话已被移除并关闭
    assert_eq!(removed, 1);
    assert!(accepted.session.is_closed());
    assert_eq!(wing.connection_count().unwrap(), 0);
}

// Managed maintenance reaps inactive sessions automatically 托管维护会自动回收失活会话
#[tokio::test]
async fn managed_maintenance_reaps_inactive_sessions() {
    let config = RustWingConfig::default()
        .with_heartbeat_interval(Duration::from_millis(10))
        .with_heartbeat_timeout(Duration::from_millis(20))
        .with_maintenance_probe_timeout(Duration::from_millis(10))
        .with_maintenance_interval(Duration::from_millis(5));
    let wing = RustWing::from_config(config).await.unwrap();
    let accepted = wing.accept_user("alice").await.unwrap();

    tokio::time::sleep(Duration::from_millis(80)).await;

    assert!(accepted.session.is_closed());
    assert_eq!(wing.connection_count().unwrap(), 0);
}

// New managers start managed maintenance when enabled new 创建的管理器会在启用时启动托管维护
#[tokio::test]
async fn new_starts_managed_maintenance_when_enabled() {
    let config = RustWingConfig::default()
        .with_heartbeat_interval(Duration::from_millis(10))
        .with_heartbeat_timeout(Duration::from_millis(20))
        .with_maintenance_probe_timeout(Duration::from_millis(10))
        .with_maintenance_interval(Duration::from_millis(5));
    let wing = RustWing::new(config);
    let accepted = wing.accept_user("alice").await.unwrap();

    tokio::time::sleep(Duration::from_millis(80)).await;

    assert!(accepted.session.is_closed());
    assert_eq!(wing.connection_count().unwrap(), 0);
}

// Managed maintenance sends a probe before removing an inactive session 托管维护会先发送探测再移除失活会话
#[tokio::test]
async fn managed_maintenance_probes_before_reaping_session() {
    let config = RustWingConfig::default()
        .with_heartbeat_interval(Duration::from_millis(10))
        .with_heartbeat_timeout(Duration::from_millis(20))
        .with_maintenance_probe_timeout(Duration::from_millis(30))
        .with_maintenance_interval(Duration::from_millis(5));
    let wing = RustWing::from_config(config).await.unwrap();
    let mut accepted = wing.accept_user("alice").await.unwrap();

    let frame = tokio::time::timeout(Duration::from_millis(80), accepted.outbound.recv())
        .await
        .unwrap()
        .unwrap();

    assert_eq!(frame.kind, FrameKind::Ping);
    assert_eq!(wing.connection_count().unwrap(), 1);
}

// Managed maintenance updates runtime stats 托管维护会更新运行统计
#[tokio::test]
async fn managed_maintenance_updates_runtime_stats() {
    let config = RustWingConfig::default()
        .with_heartbeat_interval(Duration::from_millis(10))
        .with_heartbeat_timeout(Duration::from_millis(20))
        .with_maintenance_probe_timeout(Duration::from_millis(20))
        .with_maintenance_interval(Duration::from_millis(100));
    let wing = RustWing::from_config(config).await.unwrap();
    let mut accepted = wing.accept_user("alice").await.unwrap();

    let frame = tokio::time::timeout(Duration::from_millis(160), accepted.outbound.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(frame.kind, FrameKind::Ping);
    let probed = wing.stats_snapshot().unwrap();
    assert_eq!(probed.maintenance_probes_sent_total, 1);
    assert_eq!(probed.outbound_frames_enqueued_total, 1);

    let count = wait_for_connection_count_at_most(&wing, 0, Duration::from_millis(400)).await;
    assert_eq!(count, 0);
    let reaped = wing.stats_snapshot().unwrap();
    assert_eq!(reaped.maintenance_sessions_reaped_total, 1);
}

// Activity after a probe prevents stale cleanup 探测后的活跃会阻止过期清理
#[tokio::test]
async fn activity_after_probe_keeps_session_alive() {
    let config = RustWingConfig::default()
        .with_heartbeat_interval(Duration::from_millis(10))
        .with_heartbeat_timeout(Duration::from_millis(20))
        .with_maintenance_probe_timeout(Duration::from_millis(20))
        .with_maintenance_interval(Duration::from_millis(5));
    let wing = RustWing::from_config(config).await.unwrap();
    let mut accepted = wing.accept_user("alice").await.unwrap();

    let frame = tokio::time::timeout(Duration::from_millis(80), accepted.outbound.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(frame.kind, FrameKind::Ping);

    wing.touch(&accepted.session).await.unwrap();
    tokio::time::sleep(Duration::from_millis(10)).await;

    assert!(!accepted.session.is_closed());
    assert_eq!(wing.connection_count().unwrap(), 1);
}

// Managed maintenance limits liveness probes per tick 托管维护会限制单轮存活探测数量
#[tokio::test]
async fn managed_maintenance_limits_probes_per_tick() {
    let config = RustWingConfig::default()
        .with_default_connection_policy(ConnectionPolicy::MultiSession)
        .with_heartbeat_interval(Duration::from_millis(10))
        .with_heartbeat_timeout(Duration::from_millis(20))
        .with_maintenance_probe_timeout(Duration::from_secs(1))
        .with_maintenance_interval(Duration::from_millis(100))
        .with_maintenance_max_probe_per_tick(1);
    let wing = RustWing::from_config(config).await.unwrap();
    let mut accepted = Vec::new();
    for _ in 0..3 {
        accepted.push(wing.accept_user("alice").await.unwrap());
    }

    tokio::time::sleep(Duration::from_millis(140)).await;

    let mut probed = 0;
    for session in &mut accepted {
        if let Ok(Some(frame)) =
            tokio::time::timeout(Duration::from_millis(5), session.outbound.recv()).await
        {
            assert_eq!(frame.kind, FrameKind::Ping);
            probed += 1;
        }
    }
    assert_eq!(probed, 1);
    assert_eq!(wing.connection_count().unwrap(), 3);
}

// Managed maintenance limits removals per tick 托管维护会限制单轮清理数量
#[tokio::test]
async fn managed_maintenance_limits_cleanup_per_tick() {
    let config = RustWingConfig::default()
        .with_default_connection_policy(ConnectionPolicy::MultiSession)
        .with_heartbeat_interval(Duration::from_millis(10))
        .with_heartbeat_timeout(Duration::from_millis(20))
        .with_maintenance_probe_timeout(Duration::from_millis(20))
        .with_maintenance_interval(Duration::from_millis(150))
        .with_maintenance_max_cleanup_per_tick(1)
        .with_maintenance_max_probe_per_tick(10);
    let wing = RustWing::from_config(config).await.unwrap();
    for _ in 0..3 {
        let _accepted = wing.accept_user("alice").await.unwrap();
    }

    let count = wait_for_connection_count_at_most(&wing, 2, Duration::from_millis(700)).await;
    assert_eq!(count, 2);

    tokio::time::sleep(Duration::from_millis(70)).await;
    assert_eq!(wing.connection_count().unwrap(), 2);

    let count = wait_for_connection_count_at_most(&wing, 1, Duration::from_millis(500)).await;
    assert_eq!(count, 1);
}

// Wait until the local connection count reaches an upper bound 等待本地连接数达到指定上限
async fn wait_for_connection_count_at_most(
    wing: &RustWing,
    target: usize,
    timeout: Duration,
) -> usize {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let count = wing.connection_count().unwrap();
        if count <= target || tokio::time::Instant::now() >= deadline {
            return count;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

// Start identity accepts at one barrier to exercise same-user races 通过同一屏障启动身份接入以制造同用户竞争
async fn accept_identities_concurrently(
    wing: RustWing,
    identities: Vec<Identity>,
) -> Vec<AcceptedSession> {
    let barrier = Arc::new(tokio::sync::Barrier::new(identities.len() + 1));
    let mut tasks = Vec::with_capacity(identities.len());
    for identity in identities {
        let wing = wing.clone();
        let barrier = barrier.clone();
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            wing.accept(identity).await.unwrap()
        }));
    }
    barrier.wait().await;

    let mut accepted = Vec::with_capacity(tasks.len());
    for task in tasks {
        accepted.push(task.await.unwrap());
    }
    accepted
}

// Wait until the runtime reaches the expected lifecycle status 等待运行时到达预期生命周期状态
async fn wait_for_runtime_status(
    wing: &RustWing,
    expected: RuntimeStatus,
    timeout: Duration,
) -> RuntimeStatus {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let status = wing.runtime_status();
        if status == expected || tokio::time::Instant::now() >= deadline {
            return status;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

// Presence store that fails new route registration 新路由注册会失败的在线状态存储
struct FailingPresenceStore;

#[async_trait]
impl PresenceStore for FailingPresenceStore {
    // Reject route registration for rollback tests 为回滚测试拒绝路由注册
    async fn register(&self, _route: Route, _ttl: Duration) -> Result<()> {
        Err(RustWingError::Cluster("register failed".into()))
    }

    // Reject route claims for rollback tests 为回滚测试拒绝路由仲裁
    async fn claim(
        &self,
        _route: Route,
        _policy: ConnectionPolicy,
        _ttl: Duration,
    ) -> Result<RouteClaim> {
        Err(RustWingError::Cluster("claim failed".into()))
    }

    // Remove succeeds because no route is stored 没有存储路由所以删除成功
    async fn remove(
        &self,
        _connection_type: &ConnectionType,
        _user_id: &UserId,
        _session_id: &SessionId,
    ) -> Result<()> {
        Ok(())
    }

    // Touch succeeds because no route is stored 没有存储路由所以刷新成功
    async fn touch(
        &self,
        _connection_type: &ConnectionType,
        _user_id: &UserId,
        _session_id: &SessionId,
        _ttl: Duration,
    ) -> Result<RouteRefresh> {
        Ok(RouteRefresh::Lost)
    }

    // Locate returns no routes because registration always fails 注册总是失败所以查询不到路由
    async fn locate(
        &self,
        _connection_type: &ConnectionType,
        _user_id: &UserId,
    ) -> Result<Vec<Route>> {
        Ok(Vec::new())
    }

    // Session lookup returns no routes because registration always fails 注册总是失败所以查不到会话路由
    async fn locate_session(&self, _session_id: &SessionId) -> Result<Option<Route>> {
        Ok(None)
    }

    // Route listing returns no routes because registration always fails 注册总是失败所以列不出路由
    async fn list_routes(&self, _connection_type: &ConnectionType) -> Result<Vec<Route>> {
        Ok(Vec::new())
    }

    // Global route listing returns no routes because registration always fails 注册总是失败所以列不出全局路由
    async fn list_all_routes(&self) -> Result<Vec<Route>> {
        Ok(Vec::new())
    }

    // Node listing returns no nodes because no routes are stored 没有存储路由所以没有节点
    async fn list_nodes(&self) -> Result<Vec<NodeId>> {
        Ok(Vec::new())
    }

    // Node lease registration is unused by this failing store 此失败存储不使用节点租约注册
    async fn register_node(
        &self,
        _node_id: &NodeId,
        _instance_id: &str,
        _ttl: Duration,
    ) -> Result<NodeLease> {
        Ok(NodeLease::Acquired)
    }

    // Node lease removal is unused by this failing store 此失败存储不使用节点租约删除
    async fn unregister_node(&self, _node_id: &NodeId, _instance_id: &str) -> Result<()> {
        Ok(())
    }
}

// Shared presence store used by duplicate node tests 重复节点测试使用的共享在线状态存储
#[derive(Clone, Default)]
struct SharedPresenceStore {
    // Shared in-memory presence implementation 共享内存在线状态实现
    inner: Arc<MemoryPresenceStore>,
    // Whether node registration should fail 节点注册是否应失败
    fail_node_registration: Arc<AtomicBool>,
    // Suspend lease writes before or after persistence to exercise timeout and cancellation 在持久化前后暂停租约写入以验证超时与取消
    block_node_registration: Arc<AtomicBool>,
    block_after_node_registration: Arc<AtomicBool>,
    node_registration_started: Arc<tokio::sync::Notify>,
    node_unregistered: Arc<tokio::sync::Notify>,
    fail_node_unregistration: Arc<AtomicBool>,
    // Controlled claim suspension for shutdown races 关闭竞态测试使用的可控仲裁暂停
    block_claim: Arc<AtomicBool>,
    // Pause after persistence to exercise cancellation after a backend write 在持久化后暂停，验证后端已写入时的取消
    block_after_claim: Arc<AtomicBool>,
    claim_started: Arc<tokio::sync::Notify>,
    claim_release: Arc<tokio::sync::Notify>,
    // Inject transient and stalled cleanup failures 注入短暂与停滞的清理故障
    remove_failures: Arc<AtomicUsize>,
    remove_calls: Arc<AtomicUsize>,
    block_remove: Arc<AtomicBool>,
    // Make legacy route-list calls fail in broadcast fast-path tests 广播快速路径测试中禁止旧路由列表调用
    forbid_route_listing: Arc<AtomicBool>,
    // Stall reads and refreshes independently from healthy node leases 分别挂起查询和续期，保持节点租约健康
    block_queries: Arc<AtomicBool>,
    // Fail routing after local delivery without disrupting admission 本地投递后使路由查询失败，不影响接入
    fail_queries: Arc<AtomicBool>,
    block_touch: Arc<AtomicBool>,
}

#[async_trait]
impl PresenceStore for SharedPresenceStore {
    async fn claim_for_instance(
        &self,
        route: Route,
        policy: ConnectionPolicy,
        ttl: Duration,
        instance_id: &str,
    ) -> Result<RouteClaim> {
        if self.block_claim.load(Ordering::Acquire) {
            self.claim_started.notify_one();
            self.claim_release.notified().await;
        }
        let claim = self
            .inner
            .claim_for_instance(route, policy, ttl, instance_id)
            .await?;
        if self.block_after_claim.load(Ordering::Acquire) {
            self.claim_started.notify_one();
            self.claim_release.notified().await;
        }
        Ok(claim)
    }

    async fn touch_for_instance(
        &self,
        connection_type: &ConnectionType,
        user_id: &UserId,
        session_id: &SessionId,
        ttl: Duration,
        instance_id: &str,
    ) -> Result<RouteRefresh> {
        if self.block_touch.load(Ordering::Acquire) {
            std::future::pending::<()>().await;
        }
        self.inner
            .touch_for_instance(connection_type, user_id, session_id, ttl, instance_id)
            .await
    }

    // Register a route through the shared store 通过共享存储注册路由
    async fn register(&self, route: Route, ttl: Duration) -> Result<()> {
        self.inner.register(route, ttl).await
    }

    // Claim a route through the shared store 通过共享存储原子仲裁路由
    async fn claim(
        &self,
        route: Route,
        policy: ConnectionPolicy,
        ttl: Duration,
    ) -> Result<RouteClaim> {
        self.inner.claim(route, policy, ttl).await
    }

    // Remove a route through the shared store 通过共享存储删除路由
    async fn remove(
        &self,
        connection_type: &ConnectionType,
        user_id: &UserId,
        session_id: &SessionId,
    ) -> Result<()> {
        self.remove_calls.fetch_add(1, Ordering::Relaxed);
        if self.block_remove.load(Ordering::Acquire) {
            std::future::pending::<()>().await;
        }
        if self
            .remove_failures
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |remaining| {
                remaining.checked_sub(1)
            })
            .is_ok()
        {
            return Err(RustWingError::Cluster("test route removal failed".into()));
        }
        self.inner
            .remove(connection_type, user_id, session_id)
            .await
    }

    // Refresh a route through the shared store 通过共享存储刷新路由
    async fn touch(
        &self,
        connection_type: &ConnectionType,
        user_id: &UserId,
        session_id: &SessionId,
        ttl: Duration,
    ) -> Result<RouteRefresh> {
        self.inner
            .touch(connection_type, user_id, session_id, ttl)
            .await
    }

    // Locate routes through the shared store 通过共享存储查询路由
    async fn locate(
        &self,
        connection_type: &ConnectionType,
        user_id: &UserId,
    ) -> Result<Vec<Route>> {
        if self.block_queries.load(Ordering::Acquire) {
            std::future::pending::<()>().await;
        }
        if self.fail_queries.load(Ordering::Acquire) {
            return Err(RustWingError::BackendUnavailable("test presence".into()));
        }
        self.inner.locate(connection_type, user_id).await
    }

    // Locate a session route through the shared store 通过共享存储查询会话路由
    async fn locate_session(&self, session_id: &SessionId) -> Result<Option<Route>> {
        if self.block_queries.load(Ordering::Acquire) {
            std::future::pending::<()>().await;
        }
        self.inner.locate_session(session_id).await
    }

    // List routes through the shared store 通过共享存储列出路由
    async fn list_routes(&self, connection_type: &ConnectionType) -> Result<Vec<Route>> {
        if self.block_queries.load(Ordering::Acquire) {
            std::future::pending::<()>().await;
        }
        if self.forbid_route_listing.load(Ordering::Acquire) {
            return Err(RustWingError::Cluster(
                "route listing forbidden in broadcast".into(),
            ));
        }
        self.inner.list_routes(connection_type).await
    }

    // List all routes through the shared store 通过共享存储列出全部路由
    async fn list_all_routes(&self) -> Result<Vec<Route>> {
        if self.block_queries.load(Ordering::Acquire) {
            std::future::pending::<()>().await;
        }
        if self.forbid_route_listing.load(Ordering::Acquire) {
            return Err(RustWingError::Cluster(
                "route listing forbidden in broadcast".into(),
            ));
        }
        self.inner.list_all_routes().await
    }

    // List nodes through the shared store 通过共享存储列出节点
    async fn list_nodes(&self) -> Result<Vec<NodeId>> {
        if self.block_queries.load(Ordering::Acquire) {
            std::future::pending::<()>().await;
        }
        self.inner.list_nodes().await
    }

    async fn broadcast_nodes(
        &self,
        connection_type: Option<&ConnectionType>,
    ) -> Result<Vec<NodeId>> {
        if self.block_queries.load(Ordering::Acquire) {
            std::future::pending::<()>().await;
        }
        if self.fail_queries.load(Ordering::Acquire) {
            return Err(RustWingError::BackendUnavailable("test presence".into()));
        }
        self.inner.broadcast_nodes(connection_type).await
    }

    // Register a node lease through the shared store 通过共享存储注册节点租约
    async fn register_node(
        &self,
        node_id: &NodeId,
        instance_id: &str,
        ttl: Duration,
    ) -> Result<NodeLease> {
        if self.fail_node_registration.load(Ordering::Acquire) {
            return Err(RustWingError::Cluster(
                "test node lease refresh failed".into(),
            ));
        }
        if self.block_node_registration.load(Ordering::Acquire) {
            self.node_registration_started.notify_one();
            std::future::pending::<()>().await;
        }
        let lease = self.inner.register_node(node_id, instance_id, ttl).await?;
        if self.block_after_node_registration.load(Ordering::Acquire) {
            self.node_registration_started.notify_one();
            std::future::pending::<()>().await;
        }
        Ok(lease)
    }

    // Remove a node lease through the shared store 通过共享存储删除节点租约
    async fn unregister_node(&self, node_id: &NodeId, instance_id: &str) -> Result<()> {
        if self.fail_node_unregistration.load(Ordering::Acquire) {
            return Err(RustWingError::Cluster(
                "test node lease removal failed".into(),
            ));
        }
        self.inner.unregister_node(node_id, instance_id).await?;
        self.node_unregistered.notify_one();
        Ok(())
    }
}

// Routing errors must preserve accepted local frames and the original failure 路由错误必须保留已接受的本地帧及原始故障
#[tokio::test]
async fn routing_failure_preserves_partial_delivery() {
    for system in ["default", "game"] {
        for operation in ["user", "client", "broadcast", "all"] {
            let presence = SharedPresenceStore::default();
            let publisher = RecordingPublisher::default();
            let published = publisher.published.clone();
            let wing = RustWing::with_cluster_checked(
                RustWingConfig::default()
                    .with_cluster_enabled(true)
                    .with_maintenance_enabled(false),
                Some(Cluster::new(presence.clone(), publisher)),
            )
            .await
            .unwrap();
            let mut accepted = wing
                .accept(Identity::new(system, "alice").with_client("browser"))
                .await
                .unwrap();
            presence.fail_queries.store(true, Ordering::Release);
            let frame = OutboundFrame::text("hello");
            let result = match operation {
                "user" => wing.send_to_user_in(system, "alice", frame.clone()).await,
                "client" => {
                    wing.send_to_client_in(system, "alice", Some("browser"), frame.clone())
                        .await
                }
                "broadcast" => wing.broadcast_in(system, frame.clone()).await,
                _ => wing.broadcast_all(frame.clone()).await,
            };
            assert_eq!(accepted.outbound.try_recv().unwrap(), frame);
            assert!(accepted.outbound.try_recv().is_err());
            let error = result.unwrap_err();
            assert!(std::error::Error::source(&error).is_some());
            let RustWingError::PartialDelivery { report, source } = error else {
                panic!("{operation} must retain partial delivery");
            };
            assert_eq!(report.local_sessions, 1);
            assert_eq!(report.remote_nodes, 0);
            assert_eq!(report.remote_failures, 0);
            assert!(
                matches!(*source, RustWingError::BackendUnavailable(ref name) if name == "test presence")
            );
            assert!(published.lock().unwrap().is_empty());
            wing.shutdown().await.unwrap();
        }
    }
}

// No local recipients must retain the original routing error 没有本地接收者时必须保留原始路由错误
#[tokio::test]
async fn routing_failure_without_local_delivery_keeps_original_error() {
    let presence = SharedPresenceStore::default();
    let wing = RustWing::with_cluster_checked(
        RustWingConfig::default()
            .with_cluster_enabled(true)
            .with_maintenance_enabled(false),
        Some(Cluster::new(
            presence.clone(),
            RecordingPublisher::default(),
        )),
    )
    .await
    .unwrap();
    presence.fail_queries.store(true, Ordering::Release);
    let frame = OutboundFrame::text("hello");
    for result in [
        wing.send_to_user("alice", frame.clone()).await,
        wing.send_to_client("alice", Some("browser"), frame.clone())
            .await,
        wing.broadcast(frame.clone()).await,
        wing.broadcast_all(frame).await,
    ] {
        assert!(matches!(result, Err(RustWingError::BackendUnavailable(_))));
    }
    wing.shutdown().await.unwrap();
}

// Backend deadlines must retain queued frames just like immediate failures 后端超时与即时故障一样必须保留已入队帧
#[tokio::test]
async fn routing_timeout_preserves_partial_delivery() {
    let presence = SharedPresenceStore::default();
    let wing = RustWing::with_cluster_checked(
        RustWingConfig::default()
            .with_cluster_enabled(true)
            .with_maintenance_enabled(false),
        Some(Cluster::new(
            presence.clone(),
            RecordingPublisher::default(),
        )),
    )
    .await
    .unwrap();
    let mut accepted = wing.accept_client("alice", "browser").await.unwrap();
    presence.block_queries.store(true, Ordering::Release);
    let frame = OutboundFrame::text("hello");
    let results = tokio::time::timeout(Duration::from_secs(12), async {
        tokio::join!(
            wing.send_to_user("alice", frame.clone()),
            wing.send_to_client("alice", Some("browser"), frame.clone()),
            wing.broadcast(frame.clone()),
            wing.broadcast_all(frame.clone()),
        )
    })
    .await
    .unwrap();
    for result in [results.0, results.1, results.2, results.3] {
        let RustWingError::PartialDelivery { report, source } = result.unwrap_err() else {
            panic!("timeout must retain partial delivery");
        };
        assert_eq!(report.local_sessions, 1);
        assert_eq!(report.remote_attempts(), 0);
        assert!(matches!(*source, RustWingError::Timeout(_)));
        assert_eq!(accepted.outbound.try_recv().unwrap(), frame);
    }
    assert!(accepted.outbound.try_recv().is_err());
    presence.block_queries.store(false, Ordering::Release);
    wing.shutdown().await.unwrap();
}

// A timed-out claim must undo both provisional indexes and any committed route 仲裁超时必须撤销临时索引及可能已提交的路由
async fn assert_stalled_claim_rolls_back(after_persistence: bool) {
    let presence = SharedPresenceStore::default();
    let wing = RustWing::with_cluster_checked(
        RustWingConfig::default()
            .with_cluster_enabled(true)
            .with_maintenance_enabled(false),
        Some(Cluster::new(
            presence.clone(),
            RecordingPublisher::default(),
        )),
    )
    .await
    .unwrap();
    presence
        .block_claim
        .store(!after_persistence, Ordering::Release);
    presence
        .block_after_claim
        .store(after_persistence, Ordering::Release);
    let mut events = wing.subscribe_session_events();
    let result = tokio::time::timeout(Duration::from_secs(12), wing.accept_user("alice"))
        .await
        .expect("claim must have its own deadline");
    assert!(matches!(
        result,
        Err(RustWingError::Timeout("presence claim"))
    ));
    assert_eq!(wing.connection_count().unwrap(), 0);
    assert!(presence.inner.list_all_routes().await.unwrap().is_empty());
    assert_eq!(wing.pending_presence_cleanup_count(), 0);
    assert!(events.try_recv().is_err());
    presence.block_claim.store(false, Ordering::Release);
    presence.block_after_claim.store(false, Ordering::Release);
    let accepted = wing.accept_user("alice").await.unwrap();
    assert!(!accepted.session.is_closed());
    wing.shutdown().await.unwrap();
}

#[tokio::test]
async fn stalled_claim_before_persistence_times_out_and_rolls_back() {
    assert_stalled_claim_rolls_back(false).await;
}

#[tokio::test]
async fn stalled_claim_after_persistence_times_out_and_rolls_back() {
    assert_stalled_claim_rolls_back(true).await;
}

// A backend stall cannot indefinitely block a connection reader 后端挂起不能无限阻塞连接读端
#[tokio::test]
async fn stalled_presence_refresh_times_out_and_can_recover() {
    let presence = SharedPresenceStore::default();
    let wing = RustWing::with_cluster_checked(
        RustWingConfig::default()
            .with_cluster_enabled(true)
            .with_maintenance_enabled(false),
        Some(Cluster::new(
            presence.clone(),
            RecordingPublisher::default(),
        )),
    )
    .await
    .unwrap();
    let accepted = wing.accept_user("alice").await.unwrap();
    presence.block_touch.store(true, Ordering::Release);
    let result = tokio::time::timeout(Duration::from_secs(12), wing.touch(&accepted.session))
        .await
        .expect("refresh must have its own deadline");
    assert!(matches!(
        result,
        Err(RustWingError::Timeout("presence refresh"))
    ));
    assert!(!accepted.session.is_closed());
    presence.block_touch.store(false, Ordering::Release);
    wing.handle_heartbeat(&accepted.session, Some(42))
        .await
        .unwrap();
    assert!(!accepted.session.is_closed());
    wing.shutdown().await.unwrap();
}

// Routing and diagnostic APIs share finite backend waits 路由与诊断接口均限制后端等待时间
#[tokio::test]
async fn stalled_presence_queries_time_out() {
    let presence = SharedPresenceStore::default();
    let wing = RustWing::with_cluster_checked(
        RustWingConfig::default()
            .with_cluster_enabled(true)
            .with_maintenance_enabled(false),
        Some(Cluster::new(
            presence.clone(),
            RecordingPublisher::default(),
        )),
    )
    .await
    .unwrap();
    presence.block_queries.store(true, Ordering::Release);
    let session_id = SessionId::from("remote-session");
    let system = ConnectionType::default();
    let results = tokio::time::timeout(Duration::from_secs(12), async {
        tokio::join!(
            wing.send_to_user("alice", OutboundFrame::text("hello")),
            wing.send_to_client("alice", Some("phone"), OutboundFrame::text("hello")),
            wing.send_to_session(&session_id, OutboundFrame::text("hello")),
            wing.broadcast_all(OutboundFrame::text("hello")),
            wing.list_cluster_nodes(),
            wing.list_cluster_routes(&system),
            wing.list_all_cluster_routes(),
            wing.disconnect_user("alice", "bye"),
            wing.disconnect_session(&session_id, "bye"),
            wing.disconnect_all("bye"),
        )
    })
    .await
    .expect("presence queries must have their own deadlines");
    for result in [
        results.0.map(|_| ()),
        results.1.map(|_| ()),
        results.2.map(|_| ()),
        results.3.map(|_| ()),
        results.4.map(|_| ()),
        results.5.map(|_| ()),
        results.6.map(|_| ()),
        results.7.map(|_| ()),
        results.8.map(|_| ()),
        results.9.map(|_| ()),
    ] {
        assert!(matches!(result, Err(RustWingError::Timeout(_))));
    }
    presence.block_queries.store(false, Ordering::Release);
    assert!(wing.list_all_cluster_routes().await.unwrap().is_empty());
    wing.shutdown().await.unwrap();
}

// Remote route deletion stays bounded and can be retried after the backend recovers 远端路由删除有等待期限，后端恢复后可重试
#[tokio::test]
async fn stalled_remote_route_removal_times_out_and_can_retry() {
    let presence = SharedPresenceStore::default();
    register_test_node(&presence.inner, "remote").await;
    let session_id = SessionId::from("remote-session");
    presence
        .inner
        .register(
            Route {
                connection_type: ConnectionType::default(),
                user_id: "alice".into(),
                client_id: None,
                session_id: session_id.clone(),
                node_id: "remote".into(),
            },
            Duration::from_secs(60),
        )
        .await
        .unwrap();
    let wing = RustWing::with_cluster_checked(
        RustWingConfig::default()
            .with_cluster_enabled(true)
            .with_maintenance_enabled(false),
        Some(Cluster::new(
            presence.clone(),
            RecordingPublisher::default(),
        )),
    )
    .await
    .unwrap();
    presence.block_remove.store(true, Ordering::Release);
    let result = tokio::time::timeout(
        Duration::from_secs(12),
        wing.disconnect_session(&session_id, "bye"),
    )
    .await
    .expect("remote removal must have its own deadline");
    assert!(matches!(
        result,
        Err(RustWingError::Timeout("presence route removal"))
    ));
    assert!(
        presence
            .inner
            .locate_session(&session_id)
            .await
            .unwrap()
            .is_some()
    );
    presence.block_remove.store(false, Ordering::Release);
    assert_eq!(
        wing.disconnect_session(&session_id, "bye")
            .await
            .unwrap()
            .remote_nodes,
        1
    );
    assert!(
        presence
            .inner
            .locate_session(&session_id)
            .await
            .unwrap()
            .is_none()
    );
    wing.shutdown().await.unwrap();
}

// Bounded admissions reject lock waiters and release reservations on cancellation 有界接入拒绝额外等待者，并在取消后释放预留
#[tokio::test]
async fn admission_limit_releases_capacity_after_cancellation() {
    let presence = SharedPresenceStore::default();
    presence.block_claim.store(true, Ordering::Release);
    let wing = RustWing::with_cluster_checked(
        RustWingConfig::default()
            .with_cluster_enabled(true)
            .with_maintenance_enabled(false)
            .with_resource_limits(rust_wing_core::ResourceLimits {
                max_connections: 1,
                max_concurrent_admissions: 1,
                ..rust_wing_core::ResourceLimits::default()
            }),
        Some(Cluster::new(
            presence.clone(),
            RecordingPublisher::default(),
        )),
    )
    .await
    .unwrap();
    let accepting = wing.clone();
    let task = tokio::spawn(async move { accepting.accept_user("alice").await });
    tokio::time::timeout(Duration::from_secs(1), presence.claim_started.notified())
        .await
        .unwrap();
    assert!(matches!(
        wing.accept_user("bob").await,
        Err(RustWingError::CapacityExceeded("concurrent admissions"))
    ));
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    presence.block_claim.store(false, Ordering::Release);
    let next = wing.accept_user("bob").await.unwrap();
    assert!(!next.session.is_closed());
    wing.shutdown().await.unwrap();
}

// Unresponsive presence cleanup cannot postpone a healthy local enqueue 在线清理停滞不能推迟健康会话的本地入队
#[tokio::test]
async fn slow_cleanup_does_not_block_healthy_local_delivery() {
    let presence = SharedPresenceStore::default();
    let wing = RustWing::with_cluster_checked(
        RustWingConfig::default()
            .with_cluster_enabled(true)
            .with_maintenance_enabled(false)
            .with_write_queue_capacity(1)
            .with_default_connection_policy(ConnectionPolicy::MultiSession),
        Some(Cluster::new(
            presence.clone(),
            RecordingPublisher::default(),
        )),
    )
    .await
    .unwrap();
    let mut slow = Vec::new();
    for _ in 0..20 {
        let accepted = wing.accept_user("alice").await.unwrap();
        accepted
            .session
            .enqueue(OutboundFrame::text("full"))
            .unwrap();
        slow.push(accepted);
    }
    let mut healthy = wing.accept_user("alice").await.unwrap();
    presence.block_remove.store(true, Ordering::Release);
    let sending = wing.clone();
    let task = tokio::spawn(async move {
        sending
            .send_to_user("alice", OutboundFrame::text("hello"))
            .await
    });
    let frame = tokio::time::timeout(Duration::from_millis(200), healthy.outbound.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(frame.payload, b"hello");
    assert!(slow.iter().all(|accepted| accepted.session.is_closed()));
    assert!(!healthy.session.is_closed());
    assert_eq!(wing.pending_presence_cleanup_count(), 20);
    tokio::time::timeout(Duration::from_millis(200), async {
        while presence.remove_calls.load(Ordering::Acquire) < 16 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(presence.remove_calls.load(Ordering::Acquire), 16);
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    presence.block_remove.store(false, Ordering::Release);
    wing.retry_presence_cleanup().await.unwrap();
    assert_eq!(wing.pending_presence_cleanup_count(), 0);
    wing.shutdown().await.unwrap();
}

// Register a live remote node for routing tests 为路由测试注册一个活跃远端节点
async fn register_test_node(presence: &MemoryPresenceStore, node_id: &str) {
    presence
        .register_node(
            &NodeId::from(node_id),
            &format!("instance-{node_id}"),
            Duration::from_secs(60),
        )
        .await
        .unwrap();
}

// Test publisher that records envelopes 测试用记录型发布器
#[derive(Default)]
struct RecordingPublisher {
    // Published node and envelope pairs 已发布的节点与信封组合
    published: Arc<Mutex<Vec<(NodeId, ClusterEnvelope)>>>,
    // Keep one node pending to verify per-node publish deadlines 保持一个节点挂起以验证单节点发布期限
    stalled_node: Option<NodeId>,
}

#[async_trait]
impl NodePublisher for RecordingPublisher {
    // Store each publish request for later assertions 保存每次发布请求以供后续断言
    async fn publish(&self, node_id: &NodeId, envelope: ClusterEnvelope) -> Result<()> {
        self.published
            .lock()
            .unwrap()
            .push((node_id.clone(), envelope));
        if self.stalled_node.as_ref() == Some(node_id) {
            std::future::pending::<()>().await;
        }
        Ok(())
    }
}

// Draining blocks clones' admissions while preserving established delivery 摘流阻止所有句柄接入，但保留已有连接投递
#[tokio::test]
async fn draining_preserves_existing_sessions_and_cannot_be_reversed() {
    let wing = RustWing::new(RustWingConfig::default().with_maintenance_enabled(false));
    let mut accepted = wing.accept_user("alice").await.unwrap();
    let clone = wing.clone();
    wing.start_draining();
    clone.start_draining();
    clone.set_node_subscriber_ready(false);
    clone.set_node_subscriber_ready(true);
    assert_eq!(wing.runtime_status(), RuntimeStatus::Draining);
    assert!(!clone.is_ready());
    assert!(matches!(
        clone.accept_user("bob").await,
        Err(RustWingError::RuntimeNotReady(_))
    ));
    assert!(!accepted.session.is_closed());
    assert_eq!(
        clone
            .send_to_user("alice", OutboundFrame::text("still here"))
            .await
            .unwrap()
            .local_sessions,
        1
    );
    assert_eq!(
        accepted.outbound.recv().await.unwrap().payload,
        b"still here"
    );
    wing.shutdown().await.unwrap();
    clone.start_draining();
    assert_eq!(clone.runtime_status(), RuntimeStatus::Stopped);
}

// In-flight admission must roll back when drain begins during a backend claim 后端仲裁期间开始摘流时，进行中的接入必须回滚
#[tokio::test]
async fn draining_rolls_back_in_flight_admission() {
    let presence = SharedPresenceStore::default();
    let wing = RustWing::with_cluster_checked(
        RustWingConfig::default()
            .with_cluster_enabled(true)
            .with_maintenance_enabled(false),
        Some(Cluster::new(
            presence.clone(),
            RecordingPublisher::default(),
        )),
    )
    .await
    .unwrap();
    presence.block_after_claim.store(true, Ordering::Release);
    let accepting = wing.clone();
    let task = tokio::spawn(async move { accepting.accept_user("alice").await });
    tokio::time::timeout(Duration::from_secs(1), presence.claim_started.notified())
        .await
        .unwrap();
    wing.start_draining();
    presence.claim_release.notify_one();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap(),
        Err(RustWingError::RuntimeNotReady(_))
    ));
    assert_eq!(wing.connection_count().unwrap(), 0);
    assert!(presence.inner.list_all_routes().await.unwrap().is_empty());
    wing.shutdown().await.unwrap();
}

// Lease renewal and existing routes survive the propagation window 租约续期与已有路由在传播窗口内保持有效
#[tokio::test]
async fn draining_keeps_cluster_lease_and_existing_routes_alive() {
    let presence = SharedPresenceStore::default();
    let wing = RustWing::with_cluster_checked(
        RustWingConfig::default()
            .with_cluster_enabled(true)
            .with_maintenance_enabled(false)
            .with_cluster_node_lease_ttl(Duration::from_millis(300)),
        Some(Cluster::new(
            presence.clone(),
            RecordingPublisher::default(),
        )),
    )
    .await
    .unwrap();
    let accepted = wing.accept_user("alice").await.unwrap();
    wing.start_draining();
    tokio::time::sleep(Duration::from_millis(450)).await;
    assert_eq!(wing.runtime_status(), RuntimeStatus::Draining);
    assert!(wing.health().node_lease_healthy);
    wing.touch(&accepted.session).await.unwrap();
    assert!(!accepted.session.is_closed());
    assert!(
        presence
            .inner
            .locate_session(accepted.session.id())
            .await
            .unwrap()
            .is_some()
    );
    wing.shutdown().await.unwrap();
}

// Shutdown drains admissions suspended in distributed arbitration 关闭会排空暂停于分布式仲裁中的接入
#[tokio::test]
async fn shutdown_drains_in_flight_admission() {
    let presence = SharedPresenceStore::default();
    presence.block_claim.store(true, Ordering::Release);
    let observer = presence.clone();
    let wing = RustWing::with_cluster_checked(
        RustWingConfig::default().with_cluster_enabled(true),
        Some(Cluster::new(presence, RecordingPublisher::default())),
    )
    .await
    .unwrap();
    let accepting_wing = wing.clone();
    let accepting = tokio::spawn(async move { accepting_wing.accept_user("alice").await });
    tokio::time::timeout(Duration::from_secs(2), observer.claim_started.notified())
        .await
        .unwrap();

    let stopping_wing = wing.clone();
    let stopping = tokio::spawn(async move { stopping_wing.shutdown().await });
    assert_eq!(
        wait_for_runtime_status(&wing, RuntimeStatus::Stopping, Duration::from_secs(2)).await,
        RuntimeStatus::Stopping
    );
    assert!(!stopping.is_finished());
    assert!(matches!(
        wing.accept_user("bob").await,
        Err(RustWingError::RuntimeNotReady(_))
    ));
    observer.claim_release.notify_one();

    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), accepting)
            .await
            .unwrap()
            .unwrap(),
        Err(RustWingError::RuntimeNotReady(_))
    ));
    tokio::time::timeout(Duration::from_secs(2), stopping)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(wing.runtime_status(), RuntimeStatus::Stopped);
    assert_eq!(wing.connection_count().unwrap(), 0);
    assert!(observer.inner.list_all_routes().await.unwrap().is_empty());
}

// Subscriber readiness applies to every cloned core handle 订阅器就绪状态适用于每个核心管理器句柄
#[tokio::test]
async fn subscriber_readiness_gates_cloned_manager_admissions() {
    let wing = RustWing::new(RustWingConfig::default());
    let clone = wing.clone();
    wing.set_node_subscriber_ready(false);
    assert_eq!(clone.runtime_status(), RuntimeStatus::Degraded);
    assert!(matches!(
        clone.accept_user("alice").await,
        Err(RustWingError::RuntimeNotReady(_))
    ));
    wing.set_node_subscriber_ready(true);
    clone.accept_user("alice").await.unwrap();
    wing.shutdown().await.unwrap();
    clone.set_node_subscriber_ready(true);
    assert_eq!(clone.runtime_status(), RuntimeStatus::Stopped);
}

// A reused node id cannot revive or refresh the previous instance's routes 节点标识复用不能恢复或续期前一实例的路由
#[tokio::test]
async fn node_takeover_fences_old_routes_and_claims() {
    let presence = MemoryPresenceStore::new();
    let ttl = Duration::from_secs(60);
    let route = Route {
        connection_type: ConnectionType::default(),
        user_id: "alice".into(),
        client_id: None,
        session_id: "old-session".into(),
        node_id: "node-a".into(),
    };
    presence
        .register_node(&route.node_id, "old", ttl)
        .await
        .unwrap();
    presence
        .claim_for_instance(route.clone(), ConnectionPolicy::UniqueUser, ttl, "old")
        .await
        .unwrap();
    presence
        .unregister_node(&route.node_id, "old")
        .await
        .unwrap();
    presence
        .register_node(&route.node_id, "new", ttl)
        .await
        .unwrap();

    assert!(
        presence
            .locate(&route.connection_type, &route.user_id)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        presence
            .locate_session(&route.session_id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        presence
            .list_routes(&route.connection_type)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(presence.list_all_routes().await.unwrap().is_empty());
    assert_eq!(
        presence
            .touch_for_instance(
                &route.connection_type,
                &route.user_id,
                &route.session_id,
                ttl,
                "old"
            )
            .await
            .unwrap(),
        RouteRefresh::Lost
    );
    assert!(
        presence
            .claim_for_instance(route.clone(), ConnectionPolicy::UniqueUser, ttl, "old")
            .await
            .is_err()
    );

    let current = Route {
        session_id: "new-session".into(),
        ..route.clone()
    };
    presence
        .claim_for_instance(current.clone(), ConnectionPolicy::UniqueUser, ttl, "new")
        .await
        .unwrap();
    assert_eq!(
        presence
            .touch_for_instance(
                &current.connection_type,
                &current.user_id,
                &current.session_id,
                ttl,
                "old"
            )
            .await
            .unwrap(),
        RouteRefresh::Lost
    );
    assert_eq!(
        presence.locate_session(&current.session_id).await.unwrap(),
        Some(current)
    );
}

// Physical transports remain tracked until both close handling and cleanup finish 物理传输在关闭处理与清理结束前始终被跟踪
#[tokio::test]
async fn shutdown_waits_for_transport_exit() {
    let wing = RustWing::new(RustWingConfig::default().with_maintenance_enabled(false));
    let accepted = wing.accept_user("alice").await.unwrap();
    let mut close = accepted.session.subscribe_close();
    let closing = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let task_closing = closing.clone();
    let task_release = release.clone();
    let transport = wing
        .spawn_session_transport(&accepted.session, async move {
            close.changed().await.unwrap();
            task_closing.notify_one();
            task_release.notified().await;
        })
        .unwrap();
    let stop_wing = wing.clone();
    let stopping = tokio::spawn(async move { stop_wing.shutdown().await });
    tokio::time::timeout(Duration::from_secs(1), closing.notified())
        .await
        .unwrap();
    assert!(!stopping.is_finished());
    release.notify_one();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), stopping)
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        1
    );
    transport.await.unwrap();
}

// Deadline expiry aborts a stuck transport and leaves shutdown retryable 期限耗尽时取消停滞传输并保留关闭重试能力
#[tokio::test]
async fn shutdown_deadline_aborts_stuck_transport() {
    let wing = RustWing::new(RustWingConfig::default().with_maintenance_enabled(false));
    let accepted = wing.accept_user("alice").await.unwrap();
    let transport = wing
        .spawn_session_transport(&accepted.session, std::future::pending())
        .unwrap();
    assert!(matches!(
        wing.shutdown_with_timeout(Duration::from_millis(20)).await,
        Err(RustWingError::Timeout("runtime shutdown"))
    ));
    assert!(accepted.session.is_closed());
    assert_eq!(wing.runtime_status(), RuntimeStatus::Stopping);
    let join_error = tokio::time::timeout(Duration::from_secs(1), transport)
        .await
        .unwrap()
        .unwrap_err();
    assert!(join_error.is_cancelled());
    wing.shutdown().await.unwrap();
    assert_eq!(wing.runtime_status(), RuntimeStatus::Stopped);
}

// Backend cleanup cannot prevent prompt local closure and can be retried after timeout 后端清理不能阻止本地及时关闭，超时后可重试
#[tokio::test]
async fn shutdown_deadline_retains_stalled_presence_cleanup() {
    let presence = SharedPresenceStore::default();
    let observer = presence.clone();
    let wing = RustWing::with_cluster_checked(
        RustWingConfig::default()
            .with_cluster_enabled(true)
            .with_maintenance_enabled(false),
        Some(Cluster::new(presence, RecordingPublisher::default())),
    )
    .await
    .unwrap();
    let accepted = wing.accept_user("alice").await.unwrap();
    observer.block_remove.store(true, Ordering::Release);
    assert!(matches!(
        wing.shutdown_with_timeout(Duration::from_millis(20)).await,
        Err(RustWingError::Timeout(_))
    ));
    assert!(accepted.session.is_closed());
    assert_eq!(wing.pending_presence_cleanup_count(), 1);
    observer.block_remove.store(false, Ordering::Release);
    wing.shutdown().await.unwrap();
    assert_eq!(wing.pending_presence_cleanup_count(), 0);
    assert!(observer.inner.list_all_routes().await.unwrap().is_empty());
    assert_eq!(wing.runtime_status(), RuntimeStatus::Stopped);
}

// Route retries never repeat session lifecycle events 路由重试不会重复会话生命周期事件
#[tokio::test]
async fn failed_presence_cleanup_is_retryable_without_duplicate_disconnects() {
    let presence = SharedPresenceStore::default();
    let observer = presence.clone();
    let wing = RustWing::with_cluster_checked(
        RustWingConfig::default()
            .with_cluster_enabled(true)
            .with_maintenance_enabled(false),
        Some(Cluster::new(presence, RecordingPublisher::default())),
    )
    .await
    .unwrap();
    let mut events = wing.subscribe_session_events();
    let accepted = wing.accept_user("alice").await.unwrap();
    events.recv().await.unwrap();
    observer.remove_failures.store(3, Ordering::Release);
    assert!(wing.unregister(&accepted.session).await.is_err());
    assert!(accepted.session.is_closed());
    assert_eq!(wing.pending_presence_cleanup_count(), 1);
    assert_eq!(observer.remove_calls.load(Ordering::Acquire), 3);
    let failed_stats = wing.stats_snapshot().unwrap();
    assert_eq!(failed_stats.pending_presence_cleanup, 1);
    assert_eq!(failed_stats.presence_cleanup_retries_total, 2);
    assert_eq!(failed_stats.presence_cleanup_failures_total, 1);
    assert!(
        failed_stats
            .presence_cleanup_last_error
            .as_ref()
            .unwrap()
            .contains(accepted.session.id().as_str())
    );
    assert!(
        failed_stats
            .presence_cleanup_last_error
            .as_ref()
            .unwrap()
            .contains("test route removal failed")
    );
    assert!(matches!(
        events.recv().await.unwrap(),
        SessionEvent::Disconnected { .. }
    ));
    assert_eq!(wing.retry_presence_cleanup().await.unwrap(), 1);
    assert_eq!(wing.pending_presence_cleanup_count(), 0);
    let recovered_stats = wing.stats_snapshot().unwrap();
    assert_eq!(recovered_stats.pending_presence_cleanup, 0);
    assert_eq!(recovered_stats.presence_cleanup_retries_total, 2);
    assert_eq!(recovered_stats.presence_cleanup_failures_total, 1);
    assert_eq!(
        recovered_stats.presence_cleanup_last_error,
        failed_stats.presence_cleanup_last_error
    );
    assert!(matches!(
        events.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
    wing.shutdown().await.unwrap();
}

// Managed maintenance recovers abandoned route cleanup without repeating disconnect events 托管维护自动恢复遗留路由清理，不重复断开事件
#[tokio::test]
async fn managed_cleanup_recovers_after_backend_failure() {
    let presence = SharedPresenceStore::default();
    let wing = RustWing::with_cluster_checked(
        RustWingConfig::default()
            .with_cluster_enabled(true)
            .with_maintenance_interval(Duration::from_millis(10)),
        Some(Cluster::new(
            presence.clone(),
            RecordingPublisher::default(),
        )),
    )
    .await
    .unwrap();
    let accepted = wing.accept_user("alice").await.unwrap();
    let mut events = wing.subscribe_session_events();
    presence
        .remove_failures
        .store(usize::MAX, Ordering::Release);
    assert!(wing.unregister(&accepted.session).await.is_err());
    assert_eq!(wing.pending_presence_cleanup_count(), 1);
    assert!(matches!(
        events.recv().await.unwrap(),
        SessionEvent::Disconnected { .. }
    ));
    presence.remove_failures.store(0, Ordering::Release);
    tokio::time::timeout(Duration::from_secs(2), async {
        while wing.pending_presence_cleanup_count() != 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("maintenance must retry retained routes");
    assert!(
        presence
            .inner
            .locate_session(accepted.session.id())
            .await
            .unwrap()
            .is_none()
    );
    assert!(events.try_recv().is_err());
    wing.shutdown().await.unwrap();
}

// Automatic and explicit deletion serialize, and cancellation releases their route lock 自动与显式删除串行执行，取消释放路由锁
#[tokio::test]
async fn managed_cleanup_serializes_with_explicit_retry() {
    let presence = SharedPresenceStore::default();
    let wing = RustWing::with_cluster_checked(
        RustWingConfig::default()
            .with_cluster_enabled(true)
            .with_maintenance_interval(Duration::from_millis(5)),
        Some(Cluster::new(
            presence.clone(),
            RecordingPublisher::default(),
        )),
    )
    .await
    .unwrap();
    let accepted = wing.accept_user("alice").await.unwrap();
    presence.block_remove.store(true, Ordering::Release);
    let removing = wing.clone();
    let task = tokio::spawn(async move { removing.unregister(&accepted.session).await });
    tokio::time::timeout(Duration::from_secs(1), async {
        while presence.remove_calls.load(Ordering::Acquire) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let retrying = wing.clone();
    let retry = tokio::spawn(async move { retrying.retry_presence_cleanup().await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(presence.remove_calls.load(Ordering::Acquire), 1);
    presence.block_remove.store(false, Ordering::Release);
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), retry)
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        1
    );
    assert_eq!(presence.remove_calls.load(Ordering::Acquire), 2);
    assert_eq!(wing.pending_presence_cleanup_count(), 0);
    wing.shutdown().await.unwrap();
}

// Stalled automatic retries neither block probes nor escape shutdown cancellation 自动重试停滞既不阻塞探测，也不能逃逸关闭取消
#[tokio::test]
async fn managed_cleanup_stall_keeps_probing_and_stops_on_shutdown() {
    let presence = SharedPresenceStore::default();
    let wing = RustWing::with_cluster_checked(
        RustWingConfig::default()
            .with_cluster_enabled(true)
            .with_maintenance_interval(Duration::from_millis(5))
            .with_heartbeat_interval(Duration::from_millis(5))
            .with_heartbeat_timeout(Duration::from_millis(30))
            .with_maintenance_probe_timeout(Duration::from_secs(5)),
        Some(Cluster::new(
            presence.clone(),
            RecordingPublisher::default(),
        )),
    )
    .await
    .unwrap();
    let abandoned = wing.accept_user("abandoned").await.unwrap();
    presence.block_remove.store(true, Ordering::Release);
    let removing = wing.clone();
    let task = tokio::spawn(async move { removing.unregister(&abandoned.session).await });
    tokio::time::timeout(Duration::from_secs(1), async {
        while presence.remove_calls.load(Ordering::Acquire) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    tokio::time::timeout(Duration::from_secs(1), async {
        while presence.remove_calls.load(Ordering::Acquire) < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let mut live = wing.accept_user("live").await.unwrap();
    let probe = tokio::time::timeout(Duration::from_millis(300), live.outbound.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(probe.kind, FrameKind::Ping);
    assert!(!live.session.is_closed());
    assert!(matches!(
        wing.shutdown_with_timeout(Duration::from_millis(30)).await,
        Err(RustWingError::Timeout("runtime shutdown"))
    ));
    assert!(!wing.health().maintenance_running);
    presence.block_remove.store(false, Ordering::Release);
    wing.shutdown().await.unwrap();
    assert_eq!(wing.runtime_status(), RuntimeStatus::Stopped);
    assert_eq!(wing.pending_presence_cleanup_count(), 0);
}

// A transient infrastructure failure is retried before reporting removal failure 短暂基础设施错误会在报告删除失败前重试
#[tokio::test]
async fn transient_presence_cleanup_recovers_inline() {
    let presence = SharedPresenceStore::default();
    let observer = presence.clone();
    let wing = RustWing::with_cluster_checked(
        RustWingConfig::default()
            .with_cluster_enabled(true)
            .with_maintenance_enabled(false),
        Some(Cluster::new(presence, RecordingPublisher::default())),
    )
    .await
    .unwrap();
    let accepted = wing.accept_user("alice").await.unwrap();
    observer.remove_failures.store(1, Ordering::Release);
    wing.unregister(&accepted.session).await.unwrap();
    assert_eq!(observer.remove_calls.load(Ordering::Acquire), 2);
    assert_eq!(wing.pending_presence_cleanup_count(), 0);
    let stats = wing.stats_snapshot().unwrap();
    assert_eq!(stats.presence_cleanup_retries_total, 1);
    assert_eq!(stats.presence_cleanup_failures_total, 0);
    assert!(stats.presence_cleanup_last_error.is_none());
    wing.shutdown().await.unwrap();
}

// Admission drain obeys the shutdown deadline and a later retry can complete 接入排空遵循关闭期限，后续重试仍可完成
#[tokio::test]
async fn shutdown_deadline_bounds_in_flight_admission() {
    let presence = SharedPresenceStore::default();
    let observer = presence.clone();
    observer.block_claim.store(true, Ordering::Release);
    let wing = RustWing::with_cluster_checked(
        RustWingConfig::default().with_cluster_enabled(true),
        Some(Cluster::new(presence, RecordingPublisher::default())),
    )
    .await
    .unwrap();
    let accepting_wing = wing.clone();
    let accepting = tokio::spawn(async move { accepting_wing.accept_user("alice").await });
    tokio::time::timeout(Duration::from_secs(1), observer.claim_started.notified())
        .await
        .unwrap();
    assert!(matches!(
        wing.shutdown_with_timeout(Duration::from_millis(20)).await,
        Err(RustWingError::Timeout(_))
    ));
    assert_eq!(wing.runtime_status(), RuntimeStatus::Stopping);
    observer.claim_release.notify_one();
    assert!(accepting.await.unwrap().is_err());
    wing.shutdown().await.unwrap();
    assert_eq!(wing.runtime_status(), RuntimeStatus::Stopped);
    assert_eq!(wing.connection_count().unwrap(), 0);
    assert!(observer.inner.list_all_routes().await.unwrap().is_empty());
}

// Broadcast uses backend node discovery while preserving system isolation and deduplication 广播使用后端节点发现并保留连接体系隔离与去重
#[tokio::test]
async fn broadcast_uses_node_lookup_without_loading_route_lists() {
    let presence = SharedPresenceStore::default();
    let observer = presence.clone();
    let ttl = Duration::from_secs(60);
    for node in ["node-b", "node-c"] {
        register_test_node(&observer.inner, node).await;
    }
    for (session, node, system) in [
        ("one", "node-b", "default"),
        ("two", "node-b", "default"),
        ("three", "node-c", "game"),
    ] {
        observer
            .inner
            .register(
                Route {
                    connection_type: system.into(),
                    user_id: "remote-user".into(),
                    client_id: None,
                    session_id: session.into(),
                    node_id: node.into(),
                },
                ttl,
            )
            .await
            .unwrap();
    }
    observer.forbid_route_listing.store(true, Ordering::Release);
    let publisher = RecordingPublisher::default();
    let published = publisher.published.clone();
    let wing = RustWing::with_cluster_checked(
        RustWingConfig::default()
            .with_node_id("node-a")
            .with_cluster_enabled(true)
            .with_maintenance_enabled(false),
        Some(Cluster::new(presence, publisher)),
    )
    .await
    .unwrap();
    let mut local = wing.accept_user("alice").await.unwrap();
    let report = wing
        .broadcast(OutboundFrame::text("default"))
        .await
        .unwrap();
    assert_eq!(report.local_sessions, 1);
    assert_eq!(report.remote_nodes, 1);
    assert_eq!(local.outbound.recv().await.unwrap().payload, b"default");
    let report = wing
        .broadcast_all(OutboundFrame::text("all"))
        .await
        .unwrap();
    assert_eq!(report.remote_nodes, 2);
    assert_eq!(local.outbound.recv().await.unwrap().payload, b"all");
    assert_eq!(published.lock().unwrap().len(), 3);
    wing.shutdown().await.unwrap();
}

// Neither local delivery nor broadcast can evict a session during admission 接入完成前本地投递和广播均不能挤掉会话
#[tokio::test]
async fn pending_admission_skips_delivery_until_connected() {
    for after_claim in [false, true] {
        let presence = SharedPresenceStore::default();
        presence.block_claim.store(!after_claim, Ordering::Release);
        presence
            .block_after_claim
            .store(after_claim, Ordering::Release);
        let wing = RustWing::with_cluster_checked(
            RustWingConfig::default()
                .with_cluster_enabled(true)
                .with_write_queue_capacity(1)
                .with_maintenance_enabled(false),
            Some(Cluster::new(
                presence.clone(),
                RecordingPublisher::default(),
            )),
        )
        .await
        .unwrap();
        let mut events = wing.subscribe_session_events();
        let w = wing.clone();
        let accepting = tokio::spawn(async move { w.accept_user("alice").await });
        tokio::time::timeout(Duration::from_secs(1), presence.claim_started.notified())
            .await
            .unwrap();
        let id = wing.list_sessions().unwrap().pop().unwrap().id;
        let frame = OutboundFrame::text("hello");
        assert_eq!(
            wing.broadcast_all(frame.clone())
                .await
                .unwrap()
                .local_sessions,
            0
        );
        assert_eq!(
            wing.send_to_user("alice", frame.clone())
                .await
                .unwrap()
                .local_sessions,
            0
        );
        assert_eq!(
            wing.send_to_session(&id, frame.clone())
                .await
                .unwrap()
                .local_sessions,
            0
        );
        assert_eq!(wing.broadcast_local(frame.clone()).unwrap(), 0);
        assert!(
            wing.get_session(&id)
                .unwrap()
                .unwrap()
                .enqueue(frame.clone())
                .is_err()
        );
        assert!(events.try_recv().is_err());
        presence.claim_release.notify_one();
        let mut accepted = accepting.await.unwrap().unwrap();
        assert!(!accepted.session.is_closed());
        assert!(
            matches!(events.try_recv(), Ok(SessionEvent::Connected { session }) if session.id == id)
        );
        assert!(events.try_recv().is_err());
        assert_eq!(
            wing.broadcast_all(frame.clone())
                .await
                .unwrap()
                .local_sessions,
            1
        );
        assert_eq!(accepted.outbound.try_recv().unwrap(), frame);
        wing.shutdown().await.unwrap();
        assert!(presence.inner.list_all_routes().await.unwrap().is_empty());
    }
}

// A synchronous close can win before the route is written 同步关闭可先于路由写入完成
#[tokio::test]
async fn pending_admission_closed_during_claim_rolls_back() {
    let presence = SharedPresenceStore::default();
    presence.block_claim.store(true, Ordering::Release);
    let wing = RustWing::with_cluster_checked(
        RustWingConfig::default().with_cluster_enabled(true),
        Some(Cluster::new(
            presence.clone(),
            RecordingPublisher::default(),
        )),
    )
    .await
    .unwrap();
    let mut events = wing.subscribe_session_events();
    let w = wing.clone();
    let accepting = tokio::spawn(async move { w.accept_user("alice").await });
    tokio::time::timeout(Duration::from_secs(1), presence.claim_started.notified())
        .await
        .unwrap();
    let id = wing.list_sessions().unwrap().pop().unwrap().id;
    let close = ClusterEnvelope::new_for_session(id, OutboundFrame::close("cancel"));
    assert_eq!(wing.handle_cluster_envelope(close).unwrap(), 1);
    wing.retry_presence_cleanup().await.unwrap();
    assert_eq!(presence.remove_calls.load(Ordering::Acquire), 0);
    presence.claim_release.notify_one();
    assert!(matches!(
        accepting.await.unwrap(),
        Err(RustWingError::SessionClosed)
    ));
    assert!(events.try_recv().is_err());
    assert_eq!(wing.connection_count().unwrap(), 0);
    assert!(wing.list_all_cluster_routes().await.unwrap().is_empty());
    wing.shutdown().await.unwrap();
}

// Reject invalid disconnects before local or distributed side effects 无效断开请求不得修改本地会话或集群路由
#[tokio::test]
async fn invalid_disconnect_reasons_preserve_all_targets() {
    let presence = SharedPresenceStore::default();
    let publisher = RecordingPublisher::default();
    let published = publisher.published.clone();
    let config = RustWingConfig::default().with_cluster_enabled(true);
    let a = RustWing::with_cluster_checked(
        config.clone().with_node_id("a"),
        Some(Cluster::new(presence.clone(), publisher)),
    )
    .await
    .unwrap();
    let b = RustWing::with_cluster_checked(
        config.with_node_id("b"),
        Some(Cluster::new(
            presence.clone(),
            RecordingPublisher::default(),
        )),
    )
    .await
    .unwrap();
    let local = a.accept_client("alice", "phone").await.unwrap();
    let remote = b.accept_client("alice", "pc").await.unwrap();
    let id = remote.session.id();
    for reason in [vec![0xff], vec![b'x'; 124], "好".repeat(42).into_bytes()] {
        for result in [
            a.disconnect_session(id, reason.clone()).await,
            a.disconnect_user("alice", reason.clone()).await,
            a.disconnect_client("alice", Some("phone"), reason.clone())
                .await,
            a.disconnect_all_in("default", reason.clone()).await,
            a.disconnect_all(reason).await,
        ] {
            assert!(matches!(result, Err(RustWingError::InvalidFrame(_))));
        }
    }
    assert!(published.lock().unwrap().is_empty());
    assert_eq!(a.list_all_cluster_routes().await.unwrap().len(), 2);
    assert!(!local.session.is_closed() && !remote.session.is_closed());
    assert_eq!(
        a.disconnect_session(id, "好".repeat(41))
            .await
            .unwrap()
            .remote_nodes,
        1
    );
    let envelope = published.lock().unwrap().pop().unwrap().1;
    assert_eq!(b.handle_cluster_envelope_async(envelope).await.unwrap(), 1);
    assert!(remote.session.is_closed());
    a.shutdown().await.unwrap();
    b.shutdown().await.unwrap();
}

// A replacement must fit the same small frame budget as local closes 替换通知也须满足小帧预算
#[tokio::test]
async fn replacement_respects_small_message_limit() {
    for remote_limit in [16, 8] {
        let presence = SharedPresenceStore::default();
        let publisher = RecordingPublisher::default();
        let published = publisher.published.clone();
        let mut config = RustWingConfig::default().with_cluster_enabled(true);
        config.limits.max_message_bytes = 16;
        let a = RustWing::with_cluster_checked(
            config.clone().with_node_id("a"),
            Some(Cluster::new(presence.clone(), publisher)),
        )
        .await
        .unwrap();
        // The remote node may have a smaller budget than the sender 远端节点的预算可能更小
        config.limits.max_message_bytes = remote_limit;
        let b = RustWing::with_cluster_checked(
            config.with_node_id("b"),
            Some(Cluster::new(presence, RecordingPublisher::default())),
        )
        .await
        .unwrap();
        let mut old = b.accept_user("alice").await.unwrap();
        assert!(matches!(
            a.disconnect_user("alice", "x".repeat(17)).await,
            Err(RustWingError::MessageTooLarge { limit: 16 })
        ));
        let new = a.accept_user("alice").await.unwrap();
        let envelope = published.lock().unwrap().pop().unwrap().1;
        assert_eq!(envelope.disconnect_cause, Some(DisconnectCause::Replaced));
        assert_eq!(b.handle_cluster_envelope_async(envelope).await.unwrap(), 1);
        assert!(old.session.is_closed() && !new.session.is_closed());
        assert_eq!(
            old.outbound.try_recv().unwrap(),
            OutboundFrame::close(&DisconnectCause::Replaced.close_reason()[..remote_limit])
        );
        a.shutdown().await.unwrap();
        b.shutdown().await.unwrap();
    }
}

// Suspend a batch on its first removal, then revive the other candidate 首次删除挂起期间恢复另一候选会话
#[tokio::test]
async fn manual_reap_rechecks_activity_after_cleanup_wait() {
    let presence = SharedPresenceStore::default();
    let ms = Duration::from_millis;
    let wing = RustWing::with_cluster_checked(
        RustWingConfig::default()
            .with_cluster_enabled(true)
            .with_maintenance_enabled(false)
            .with_heartbeat_interval(ms(10))
            .with_heartbeat_timeout(ms(250)),
        Some(Cluster::new(
            presence.clone(),
            RecordingPublisher::default(),
        )),
    )
    .await
    .unwrap();
    let a = wing.accept_user("alice").await.unwrap();
    let b = wing.accept_user("bob").await.unwrap();
    tokio::time::sleep(ms(270)).await;
    presence.remove_failures.store(1, Ordering::Release);
    let reap = wing.reap_inactive_sessions();
    tokio::pin!(reap);
    tokio::select! {
        biased;
        _ = &mut reap => panic!("first cleanup should be retrying"),
        _ = std::future::ready(()) => {}
    }
    assert_eq!(presence.remove_calls.load(Ordering::Acquire), 1);
    let other = if a.session.is_closed() { b } else { a };
    wing.touch(&other.session).await.unwrap();
    assert_eq!(reap.await.unwrap(), 1);
    assert!(!other.session.is_closed());
    assert_eq!(wing.list_all_cluster_routes().await.unwrap().len(), 1);
    wing.shutdown().await.unwrap();
}

// Concurrent reapers only count the sessions they actually remove 并发回收只统计各自实际移除的会话
#[tokio::test]
async fn concurrent_reapers_count_each_session_once() {
    let presence = SharedPresenceStore::default();
    let ms = Duration::from_millis;
    let wing = RustWing::with_cluster_checked(
        RustWingConfig::default()
            .with_cluster_enabled(true)
            .with_maintenance_enabled(false)
            .with_heartbeat_interval(ms(5))
            .with_heartbeat_timeout(ms(10)),
        Some(Cluster::new(
            presence.clone(),
            RecordingPublisher::default(),
        )),
    )
    .await
    .unwrap();
    let a = wing.accept_user("alice").await.unwrap();
    let b = wing.accept_user("bob").await.unwrap();
    tokio::time::sleep(ms(20)).await;
    presence.remove_failures.store(1, Ordering::Release);
    let (first, second) =
        tokio::join!(wing.reap_inactive_sessions(), wing.reap_inactive_sessions());
    assert_eq!(first.unwrap() + second.unwrap(), 2);
    assert!(a.session.is_closed() && b.session.is_closed());
    assert!(wing.list_all_cluster_routes().await.unwrap().is_empty());
    wing.shutdown().await.unwrap();
}

// Unrepresentable deadlines must fail without poisoning shared state 时间越界应返回错误且不污染共享状态
#[tokio::test]
async fn oversized_deadlines_preserve_runtime_and_routes() {
    let config = RustWingConfig::default()
        .with_cluster_enabled(true)
        .with_cluster_route_ttl(Duration::MAX);
    assert!(matches!(
        config.validate(),
        Err(RustWingError::InvalidConfig(_))
    ));
    let wing = RustWing::new(RustWingConfig::default());
    assert!(matches!(
        wing.shutdown_with_timeout(Duration::MAX).await,
        Err(RustWingError::InvalidConfig(_))
    ));
    assert!(wing.is_ready());
    wing.shutdown().await.unwrap();
    let store = MemoryPresenceStore::new();
    assert!(matches!(
        store
            .register_node(&NodeId::from("node"), "owner", Duration::MAX)
            .await,
        Err(RustWingError::InvalidConfig(_))
    ));
    register_test_node(&store, "node").await;
    let route = Route {
        node_id: "node".into(),
        connection_type: "default".into(),
        user_id: "alice".into(),
        session_id: "one".into(),
        client_id: None,
    };
    store
        .register(route.clone(), Duration::from_secs(60))
        .await
        .unwrap();
    let mut other = route.clone();
    other.session_id = "two".into();
    assert!(store.register(other.clone(), Duration::MAX).await.is_err());
    assert!(
        store
            .claim(other, ConnectionPolicy::UniqueUser, Duration::MAX)
            .await
            .is_err()
    );
    assert!(
        store
            .touch(
                &route.connection_type,
                &route.user_id,
                &route.session_id,
                Duration::MAX
            )
            .await
            .is_err()
    );
    assert_eq!(store.list_all_routes().await.unwrap(), vec![route]);
}

// A timely Pong must refresh the existing route before expiry 及时回应探测须能在路由失效前续期
#[tokio::test]
async fn clustered_probe_precedes_route_expiry() {
    let ms = Duration::from_millis;
    let config = RustWingConfig::default()
        .with_cluster_enabled(true)
        .with_heartbeat_interval(ms(100))
        .with_heartbeat_timeout(ms(500))
        .with_maintenance_interval(ms(15))
        .with_maintenance_probe_timeout(ms(50))
        .with_cluster_route_ttl(ms(500));
    let wing = RustWing::with_cluster_checked(
        config,
        Some(Cluster::new(
            MemoryPresenceStore::new(),
            RecordingPublisher::default(),
        )),
    )
    .await
    .unwrap();
    let mut peer = wing.accept_user("idle").await.unwrap();
    let silent = wing.accept_user("silent").await.unwrap();
    let ping = tokio::time::timeout(ms(1500), peer.outbound.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ping.kind, FrameKind::Ping);
    wing.touch(&peer.session).await.unwrap();
    assert!(!peer.session.is_closed());
    tokio::time::sleep(ms(90)).await;
    assert!(!silent.session.is_closed());
    assert_eq!(wing.list_all_cluster_routes().await.unwrap().len(), 2);
    // Keep answering beyond the initial TTL while the silent peer times out 持续响应至初始路由到期后，静默会话应被回收
    tokio::time::timeout(ms(1500), async {
        while !silent.session.is_closed() {
            assert_eq!(peer.outbound.recv().await.unwrap().kind, FrameKind::Ping);
            wing.touch(&peer.session).await.unwrap();
        }
    })
    .await
    .unwrap();
    assert!(!peer.session.is_closed());
    let routes = wing.list_all_cluster_routes().await.unwrap();
    assert_eq!(routes.len(), 1);
    assert_eq!(&routes[0].session_id, peer.session.id());
    wing.shutdown().await.unwrap();
}

// Cancellation before a presence write cannot leave a provisional local session 取消在线状态写入前的接入不得遗留本地临时会话
#[tokio::test]
async fn cancelled_admission_before_claim_removes_local_state() {
    let presence = SharedPresenceStore::default();
    let observer = presence.clone();
    observer.block_claim.store(true, Ordering::Release);
    let wing = RustWing::with_cluster_checked(
        RustWingConfig::default()
            .with_cluster_enabled(true)
            .with_maintenance_enabled(false),
        Some(Cluster::new(presence, RecordingPublisher::default())),
    )
    .await
    .unwrap();
    let mut events = wing.subscribe_session_events();
    let accepting_wing = wing.clone();
    let accepting = tokio::spawn(async move { accepting_wing.accept_user("alice").await });
    tokio::time::timeout(Duration::from_secs(1), observer.claim_started.notified())
        .await
        .unwrap();
    let provisional = wing.list_sessions().unwrap().pop().unwrap();
    let session = wing.get_session(&provisional.id).unwrap().unwrap();
    accepting.abort();
    assert!(accepting.await.unwrap_err().is_cancelled());
    assert_eq!(wing.connection_count().unwrap(), 0);
    assert!(session.is_closed());
    wing.retry_presence_cleanup().await.unwrap();
    assert!(observer.inner.list_all_routes().await.unwrap().is_empty());
    assert!(matches!(
        events.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
    wing.shutdown().await.unwrap();
}

// Cancellation after a presence write schedules cleanup without a false Connected event 在线状态写入后取消会安排清理且不错误发出 Connected 事件
#[tokio::test]
async fn cancelled_admission_after_claim_cleans_persisted_route() {
    let presence = SharedPresenceStore::default();
    let observer = presence.clone();
    observer.block_after_claim.store(true, Ordering::Release);
    let wing = RustWing::with_cluster_checked(
        RustWingConfig::default()
            .with_cluster_enabled(true)
            .with_maintenance_enabled(false),
        Some(Cluster::new(presence, RecordingPublisher::default())),
    )
    .await
    .unwrap();
    let mut events = wing.subscribe_session_events();
    let accepting_wing = wing.clone();
    let accepting = tokio::spawn(async move { accepting_wing.accept_user("alice").await });
    tokio::time::timeout(Duration::from_secs(1), observer.claim_started.notified())
        .await
        .unwrap();
    let route = observer
        .inner
        .list_all_routes()
        .await
        .unwrap()
        .pop()
        .unwrap();
    let session = wing.get_session(&route.session_id).unwrap().unwrap();
    accepting.abort();
    assert!(accepting.await.unwrap_err().is_cancelled());
    assert_eq!(wing.connection_count().unwrap(), 0);
    assert!(session.is_closed());
    wing.retry_presence_cleanup().await.unwrap();
    assert!(
        observer
            .inner
            .locate_session(&route.session_id)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(wing.pending_presence_cleanup_count(), 0);
    assert!(matches!(
        events.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
    wing.shutdown().await.unwrap();
}

// A failed asynchronous rollback remains visible and retryable after caller cancellation 调用方取消后，异步回滚失败仍须可见且可重试
#[tokio::test]
async fn cancelled_admission_retains_failed_presence_cleanup() {
    let presence = SharedPresenceStore::default();
    let observer = presence.clone();
    observer.block_after_claim.store(true, Ordering::Release);
    let wing = RustWing::with_cluster_checked(
        RustWingConfig::default()
            .with_cluster_enabled(true)
            .with_maintenance_enabled(false),
        Some(Cluster::new(presence, RecordingPublisher::default())),
    )
    .await
    .unwrap();
    let mut events = wing.subscribe_session_events();
    let accepting_wing = wing.clone();
    let accepting = tokio::spawn(async move { accepting_wing.accept_user("alice").await });
    tokio::time::timeout(Duration::from_secs(1), observer.claim_started.notified())
        .await
        .unwrap();
    observer.remove_failures.store(3, Ordering::Release);
    accepting.abort();
    assert!(accepting.await.unwrap_err().is_cancelled());
    tokio::time::timeout(Duration::from_secs(2), async {
        while observer.remove_calls.load(Ordering::Acquire) < 3 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(wing.connection_count().unwrap(), 0);
    assert_eq!(wing.pending_presence_cleanup_count(), 1);
    assert_eq!(wing.retry_presence_cleanup().await.unwrap(), 1);
    assert_eq!(wing.pending_presence_cleanup_count(), 0);
    assert!(observer.inner.list_all_routes().await.unwrap().is_empty());
    assert!(matches!(
        events.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
    wing.shutdown().await.unwrap();
}

// Managed transport completion owns final session cleanup 托管传输完成时负责最终会话清理
#[tokio::test]
async fn managed_transport_completion_unregisters_session() {
    let wing = RustWing::new(RustWingConfig::default().with_maintenance_enabled(false));
    let mut events = wing.subscribe_session_events();
    let accepted = wing.accept_user("alice").await.unwrap();
    events.recv().await.unwrap();
    wing.spawn_session_transport(&accepted.session, async {})
        .unwrap()
        .await
        .unwrap();
    assert_eq!(wing.connection_count().unwrap(), 0);
    assert!(accepted.session.is_closed());
    assert!(matches!(
        events.recv().await.unwrap(),
        SessionEvent::Disconnected {
            cause: DisconnectCause::Unregistered,
            ..
        }
    ));
    wing.unregister(&accepted.session).await.unwrap();
    assert!(matches!(
        events.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
    wing.shutdown().await.unwrap();
}

// Aborting a managed transport must close its session as well as its task 取消托管传输时必须同时关闭会话与任务
#[tokio::test]
async fn managed_transport_abort_unregisters_session() {
    let presence = SharedPresenceStore::default();
    let observer = presence.clone();
    let wing = RustWing::with_cluster_checked(
        RustWingConfig::default()
            .with_cluster_enabled(true)
            .with_maintenance_enabled(false),
        Some(Cluster::new(presence, RecordingPublisher::default())),
    )
    .await
    .unwrap();
    let mut events = wing.subscribe_session_events();
    let accepted = wing.accept_user("alice").await.unwrap();
    events.recv().await.unwrap();
    observer.remove_failures.store(3, Ordering::Release);
    let task = wing
        .spawn_session_transport(&accepted.session, std::future::pending())
        .unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert_eq!(wing.connection_count().unwrap(), 0);
    assert!(accepted.session.is_closed());
    assert!(
        matches!(events.recv().await.unwrap(), SessionEvent::Disconnected { cause: DisconnectCause::TransportError { message }, .. } if message.contains("cancelled"))
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        while observer.remove_calls.load(Ordering::Acquire) < 3 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(wing.pending_presence_cleanup_count(), 1);
    wing.retry_presence_cleanup().await.unwrap();
    assert!(
        observer
            .inner
            .locate_session(accepted.session.id())
            .await
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        events.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
    wing.shutdown().await.unwrap();
}

// Panic cleanup remains effective even if the integration never calls unregister 集成层未调用 unregister 时 panic 清理仍须生效
#[tokio::test]
async fn managed_transport_panic_unregisters_session() {
    let wing = RustWing::new(RustWingConfig::default().with_maintenance_enabled(false));
    let mut events = wing.subscribe_session_events();
    let accepted = wing.accept_user("alice").await.unwrap();
    events.recv().await.unwrap();
    let task = wing
        .spawn_session_transport(&accepted.session, async {
            panic!("test transport panic");
        })
        .unwrap();
    assert!(task.await.unwrap_err().is_panic());
    assert_eq!(wing.connection_count().unwrap(), 0);
    assert!(accepted.session.is_closed());
    assert!(matches!(
        events.recv().await.unwrap(),
        SessionEvent::Disconnected {
            cause: DisconnectCause::TransportError { .. },
            ..
        }
    ));
    wing.shutdown().await.unwrap();
}

// Explicit integration causes take precedence over automatic transport cleanup 集成层显式原因优先于传输自动清理
#[tokio::test]
async fn managed_transport_cleanup_preserves_explicit_disconnect_cause() {
    let wing = RustWing::new(RustWingConfig::default().with_maintenance_enabled(false));
    let mut events = wing.subscribe_session_events();
    let accepted = wing.accept_user("alice").await.unwrap();
    events.recv().await.unwrap();
    let transport_wing = wing.clone();
    let session = accepted.session.clone();
    let cause = DisconnectCause::ClientClosed {
        code: Some(1000),
        reason: Some("client done".into()),
    };
    let expected = cause.clone();
    wing.spawn_session_transport(&accepted.session, async move {
        transport_wing
            .unregister_with_cause(&session, cause)
            .await
            .unwrap();
    })
    .unwrap()
    .await
    .unwrap();
    assert!(
        matches!(events.recv().await.unwrap(), SessionEvent::Disconnected { cause, .. } if cause == expected)
    );
    assert!(matches!(
        events.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
    wing.shutdown().await.unwrap();
}

// A deferred cleanup job cannot recreate an obligation already completed by an explicit retry 延迟清理任务不能重建显式重试已完成的清理责任
#[tokio::test]
async fn deferred_cleanup_does_not_requeue_completed_route_removal() {
    let presence = SharedPresenceStore::default();
    let observer = presence.clone();
    let wing = RustWing::with_cluster_checked(
        RustWingConfig::default()
            .with_cluster_enabled(true)
            .with_maintenance_enabled(false),
        Some(Cluster::new(presence, RecordingPublisher::default())),
    )
    .await
    .unwrap();
    let accepted = wing.accept_user("alice").await.unwrap();
    wing.send_local(
        &ConnectionType::default(),
        &UserId::from("alice"),
        OutboundFrame::close("done"),
    )
    .unwrap();
    // The synchronous close queued its worker, but this ready retry completes before yielding 同步关闭已排入后台任务，但此立即就绪的重试会在让出执行前完成
    assert_eq!(wing.retry_presence_cleanup().await.unwrap(), 1);
    assert_eq!(wing.pending_presence_cleanup_count(), 0);
    observer.block_remove.store(true, Ordering::Release);
    for _ in 0..3 {
        tokio::task::yield_now().await;
    }
    assert_eq!(wing.pending_presence_cleanup_count(), 0);
    assert_eq!(observer.remove_calls.load(Ordering::Acquire), 1);
    assert!(accepted.session.is_closed());
    observer.block_remove.store(false, Ordering::Release);
    wing.shutdown().await.unwrap();
}

// Releasing the manager also closes a cancelled transport's retained session 释放管理器时也会关闭被取消传输所保留的会话
#[tokio::test]
async fn dropping_manager_closes_managed_transport_session() {
    let wing = RustWing::new(RustWingConfig::default().with_maintenance_enabled(false));
    let accepted = wing.accept_user("alice").await.unwrap();
    let task = wing
        .spawn_session_transport(&accepted.session, std::future::pending())
        .unwrap();
    drop(wing);
    assert!(
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap_err()
            .is_cancelled()
    );
    assert!(accepted.session.is_closed());
}

// Entered handles may outlive their runtime; rejected startup must not deadlock or retain a session 进入的句柄可能比运行时存活更久；启动被拒绝时不得死锁或保留会话
#[test]
fn managed_transport_start_on_stopped_runtime_closes_session() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let wing = RustWing::new(RustWingConfig::default().with_maintenance_enabled(false));
    let accepted = runtime.block_on(wing.accept_user("alice")).unwrap();
    let handle = runtime.handle().clone();
    drop(runtime);
    let _entered = handle.enter();
    let task = wing
        .spawn_session_transport(&accepted.session, std::future::pending())
        .unwrap();
    assert!(task.is_finished());
    assert!(accepted.session.is_closed());
    assert_eq!(wing.connection_count().unwrap(), 0);
}

// Managed transport gauges follow allocation and cancellation rather than session count 托管传输指标跟随任务登记与取消，而不是会话数量
#[tokio::test]
async fn stats_track_active_transports() {
    let wing = RustWing::new(RustWingConfig::default().with_maintenance_enabled(false));
    let accepted = wing.accept_user("alice").await.unwrap();
    assert_eq!(wing.stats_snapshot().unwrap().active_transports, 0);
    let task = wing
        .spawn_session_transport(&accepted.session, std::future::pending())
        .unwrap();
    assert_eq!(wing.stats_snapshot().unwrap().active_transports, 1);
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let stats = wing.stats_snapshot().unwrap();
    assert_eq!(stats.active_transports, 0);
    assert_eq!(stats.local_connections, 0);
    assert_eq!(stats.pending_presence_cleanup, 0);
    wing.shutdown().await.unwrap();
}

// Queue saturation is counted once per disconnected session 队列饱和按断开会话去重计数
#[tokio::test]
async fn stats_count_queue_full_disconnect_once() {
    let wing = RustWing::new(
        RustWingConfig::default()
            .with_maintenance_enabled(false)
            .with_write_queue_capacity(1),
    );
    let accepted = wing.accept_user("alice").await.unwrap();
    wing.send_to_user("alice", OutboundFrame::text("one"))
        .await
        .unwrap();
    wing.send_to_user("alice", OutboundFrame::text("two"))
        .await
        .unwrap();
    assert_eq!(
        wing.stats_snapshot()
            .unwrap()
            .outbound_queue_full_disconnects_total,
        1
    );
    assert!(
        !wing
            .unregister_with_cause(&accepted.session, DisconnectCause::OutboundQueueFull)
            .await
            .unwrap()
    );
    assert_eq!(
        wing.stats_snapshot()
            .unwrap()
            .outbound_queue_full_disconnects_total,
        1
    );
    wing.shutdown().await.unwrap();
}
