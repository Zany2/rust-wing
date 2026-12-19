use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use rust_wing_adapter::{
    MemoryPresenceAdapter, NodePublisherAdapter, PresenceStoreAdapter, cluster_from_adapters,
    rust_wing_from_adapters,
};
use rust_wing_core::{
    ClusterConfig, ClusterEnvelope, ConnectionPolicy, ConnectionType, NodeId, OutboundFrame,
    Result, Route, RouteRefresh, RustWing, RustWingConfig, SessionId, UserId,
};

// Memory adapter can be bridged into the core cluster 内存适配器可桥接到核心集群
#[tokio::test]
async fn memory_adapter_bridges_into_core_cluster() {
    // Seed a remote route through the adapter 通过适配器写入远端路由
    let presence = MemoryPresenceAdapter::new();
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

    // Build a core cluster from adapter implementations 从适配器实现构建核心集群
    let publisher = RecordingPublisher::default();
    let published = publisher.published.clone();
    let cluster = cluster_from_adapters(presence, publisher);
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

    // Send through the cluster route 通过集群路由发送消息
    let report = wing
        .send_to_user("alice", OutboundFrame::text("hello"))
        .await
        .unwrap();

    // Confirm the bridged publisher received the message 确认桥接发布器收到消息
    let published = published.lock().unwrap();
    assert_eq!(report.local_sessions, 0);
    assert_eq!(report.remote_nodes, 1);
    assert_eq!(published.len(), 1);
    assert_eq!(published[0].0, NodeId::from("node-b"));
}

// RustWing can be built from independently selected adapters RustWing 可以通过独立选择的适配器构建
#[tokio::test]
async fn rust_wing_from_adapters_composes_presence_and_publisher() {
    // Seed a remote route in the selected presence store 在选定路由存储中写入远端路由
    let presence = MemoryPresenceAdapter::new();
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

    // Use an independently selected publisher 使用独立选择的发布器
    let publisher = RecordingPublisher::default();
    let published = publisher.published.clone();
    let wing = rust_wing_from_adapters(
        RustWingConfig::default().with_node_id("node-a"),
        presence,
        publisher,
    )
    .await
    .unwrap();

    let report = wing
        .send_to_user("alice", OutboundFrame::text("hello"))
        .await
        .unwrap();

    let published = published.lock().unwrap();
    assert_eq!(report.local_sessions, 0);
    assert_eq!(report.remote_nodes, 1);
    assert_eq!(published.len(), 1);
    assert_eq!(published[0].0, NodeId::from("node-b"));
}

// Memory adapter claims displace old owners and reject their refreshes 内存适配器仲裁会替换旧所有者并拒绝其续期
#[tokio::test]
async fn memory_adapter_claim_prevents_displaced_route_refresh() {
    let presence = MemoryPresenceAdapter::new();
    for node_id in ["node-a", "node-b"] {
        presence
            .register_node(
                &NodeId::from(node_id),
                &format!("instance-{node_id}"),
                Duration::from_secs(60),
            )
            .await
            .unwrap();
    }
    let old_route = Route {
        connection_type: ConnectionType::from("default"),
        user_id: UserId::from("alice"),
        client_id: None,
        session_id: SessionId::from("session-a"),
        node_id: NodeId::from("node-a"),
    };
    let new_route = Route {
        session_id: SessionId::from("session-b"),
        node_id: NodeId::from("node-b"),
        ..old_route.clone()
    };
    presence
        .claim(
            old_route.clone(),
            ConnectionPolicy::UniqueUser,
            Duration::from_secs(60),
        )
        .await
        .unwrap();
    let claim = presence
        .claim(
            new_route.clone(),
            ConnectionPolicy::UniqueUser,
            Duration::from_secs(60),
        )
        .await
        .unwrap();

    assert_eq!(claim.displaced, vec![old_route.clone()]);
    assert_eq!(
        presence
            .touch(
                &old_route.connection_type,
                &old_route.user_id,
                &old_route.session_id,
                Duration::from_secs(60),
            )
            .await
            .unwrap(),
        RouteRefresh::Lost
    );
    assert_eq!(
        presence
            .locate(&new_route.connection_type, &new_route.user_id)
            .await
            .unwrap(),
        vec![new_route]
    );
}

// Invalid deadlines must leave leases and competing routes intact 时间越界不得破坏租约或其他路由
#[tokio::test]
async fn memory_adapter_rejects_oversized_deadlines() {
    let store = MemoryPresenceAdapter::new();
    let ttl = Duration::from_secs(60);
    let route = Route {
        node_id: "node".into(),
        connection_type: ConnectionType::default(),
        user_id: "alice".into(),
        session_id: "one".into(),
        client_id: None,
    };
    store
        .register_node(&route.node_id, "owner", ttl)
        .await
        .unwrap();
    store.register(route.clone(), ttl).await.unwrap();
    let other = Route {
        session_id: "two".into(),
        ..route.clone()
    };
    assert!(
        store
            .register_node(&route.node_id, "owner", Duration::MAX)
            .await
            .is_err()
    );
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

// Test publisher adapter that records envelopes 测试用记录型发布适配器
#[derive(Default)]
struct RecordingPublisher {
    // Published node and envelope pairs 已发布的节点和信封
    published: Arc<Mutex<Vec<(NodeId, ClusterEnvelope)>>>,
}

#[async_trait]
impl NodePublisherAdapter for RecordingPublisher {
    // Store each publish request for assertions 保存发布请求用于断言
    async fn publish(&self, node_id: &NodeId, envelope: ClusterEnvelope) -> Result<()> {
        self.published
            .lock()
            .unwrap()
            .push((node_id.clone(), envelope));
        Ok(())
    }
}

// The adapter bridge must preserve instance checks rather than use trait fallbacks 适配器桥接必须保留实例校验而不是使用契约回退
#[tokio::test]
async fn memory_bridge_fences_reused_node_id() {
    use rust_wing_adapter::PresenceStoreBridge;
    use rust_wing_core::PresenceStore;

    let presence = PresenceStoreBridge::new(MemoryPresenceAdapter::new());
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
            .locate_session(&route.session_id)
            .await
            .unwrap()
            .is_none()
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

    let current = Route {
        session_id: "new-session".into(),
        ..route.clone()
    };
    presence
        .claim_for_instance(current.clone(), ConnectionPolicy::UniqueUser, ttl, "new")
        .await
        .unwrap();
    assert!(
        presence
            .claim_for_instance(route, ConnectionPolicy::UniqueUser, ttl, "old")
            .await
            .is_err()
    );
    assert_eq!(
        presence.locate_session(&current.session_id).await.unwrap(),
        Some(current)
    );
}
