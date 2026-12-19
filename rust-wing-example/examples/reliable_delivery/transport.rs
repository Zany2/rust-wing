use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use rust_wing_core::{
    Cluster, ClusterEnvelope, MemoryPresenceStore, NodeId, NodePublisher, PresenceStore, Result,
    Route, RustWing, RustWingConfig, RustWingError, Session,
};

// In-process link to the tablet node. Fail only its first publish 进程内模拟平板节点，仅首次发布失败
struct DemoLink {
    peer: RustWing,
    fail_next: AtomicBool,
}

#[async_trait]
impl NodePublisher for DemoLink {
    async fn publish(&self, node: &NodeId, envelope: ClusterEnvelope) -> Result<()> {
        if node != &self.peer.config().node_id {
            return Err(RustWingError::Cluster("unknown demo node".into()));
        }
        if self.fail_next.swap(false, Ordering::Relaxed) {
            return Err(RustWingError::Cluster("simulated publish failure".into()));
        }
        self.peer.handle_cluster_envelope_async(envelope).await?;
        Ok(())
    }
}

// Register the single remote device for this short demo 短时演示只需注册一条远端设备路由
pub(super) async fn sender(peer: &RustWing, tablet: &Session) -> Result<RustWing> {
    let routes = MemoryPresenceStore::new();
    let ttl = Duration::from_secs(60);
    routes
        .register_node(tablet.node_id(), "demo-peer", ttl)
        .await?;
    routes
        .register(
            Route {
                node_id: tablet.node_id().clone(),
                session_id: tablet.id().clone(),
                connection_type: tablet.connection_type().clone(),
                user_id: tablet.user_id().clone(),
                client_id: tablet.client_id().cloned(),
            },
            ttl,
        )
        .await?;
    let link = DemoLink {
        peer: peer.clone(),
        fail_next: AtomicBool::new(true),
    };
    RustWing::with_cluster_checked(
        RustWingConfig::default().with_cluster_enabled(true),
        Some(Cluster::new(routes, link)),
    )
    .await
}
