#![cfg(all(
    feature = "redis",
    any(feature = "nats", all(feature = "kafka", not(windows)))
))]

use std::time::Duration;

use rust_wing_adapter::{
    DistributedRuntimeConfig, DistributedRustWing, NodeTransportConfig, RedisPresenceConfig,
};
use rust_wing_core::{NodeId, OutboundFrame, RustWingConfig};

// Redis routing and each transport must agree after a node id is released and reused 节点标识释放复用后 Redis 路由与各消息传输必须保持一致
async fn verify_distributed_transport(transport: NodeTransportConfig) {
    tokio::time::timeout(Duration::from_secs(90), async {
        let redis =
            std::env::var("RUST_WING_TEST_REDIS_URL").expect("set RUST_WING_TEST_REDIS_URL");
        let config = DistributedRuntimeConfig::new(
            RedisPresenceConfig::new(redis).with_key_prefix(NodeId::generate().to_string()),
            transport,
        );
        let first = DistributedRustWing::connect(
            RustWingConfig::default().with_maintenance_enabled(false),
            config.clone(),
        )
        .await
        .unwrap();
        let second_config = RustWingConfig::default().with_maintenance_enabled(false);
        let second = DistributedRustWing::connect(second_config.clone(), config.clone())
            .await
            .unwrap();
        let mut accepted = second.wing().accept_user("alice").await.unwrap();
        let frame = OutboundFrame::text("remote delivery");
        let report = first
            .wing()
            .send_to_user("alice", frame.clone())
            .await
            .unwrap();
        assert_eq!(report.local_sessions, 0);
        assert_eq!(report.remote_nodes, 1);
        assert_eq!(report.remote_failures, 0);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(10), accepted.outbound.recv())
                .await
                .unwrap()
                .unwrap(),
            frame
        );
        let previous_id = accepted.session.id().clone();
        assert_eq!(second.shutdown().await.unwrap(), 1);
        assert!(
            first
                .wing()
                .list_all_cluster_routes()
                .await
                .unwrap()
                .is_empty()
        );

        let replacement = DistributedRustWing::connect(second_config, config)
            .await
            .unwrap();
        let mut accepted = replacement.wing().accept_user("alice").await.unwrap();
        assert_ne!(accepted.session.id(), &previous_id);
        let frame = OutboundFrame::text("after node reuse");
        let report = first
            .wing()
            .send_to_session(accepted.session.id(), frame.clone())
            .await
            .unwrap();
        assert_eq!(report.remote_nodes, 1);
        assert_eq!(report.remote_failures, 0);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(10), accepted.outbound.recv())
                .await
                .unwrap()
                .unwrap(),
            frame
        );
        replacement.shutdown().await.unwrap();
        assert!(
            first
                .wing()
                .list_all_cluster_routes()
                .await
                .unwrap()
                .is_empty()
        );
        first.shutdown().await.unwrap();
    })
    .await
    .unwrap();
}

#[cfg(feature = "nats")]
#[tokio::test]
#[ignore = "requires RUST_WING_TEST_REDIS_URL and RUST_WING_TEST_NATS_URL"]
async fn nats_managed_nodes_route_and_release_leases() {
    let url = std::env::var("RUST_WING_TEST_NATS_URL").expect("set RUST_WING_TEST_NATS_URL");
    let transport = rust_wing_adapter::NatsPublisherConfig::new(url)
        .with_subject_prefix(NodeId::generate().to_string());
    verify_distributed_transport(transport.into()).await;
}

#[cfg(all(feature = "kafka", not(windows)))]
#[tokio::test]
#[ignore = "requires RUST_WING_TEST_REDIS_URL and RUST_WING_TEST_KAFKA_BROKERS"]
async fn kafka_managed_nodes_route_and_release_leases() {
    let brokers =
        std::env::var("RUST_WING_TEST_KAFKA_BROKERS").expect("set RUST_WING_TEST_KAFKA_BROKERS");
    let transport = rust_wing_adapter::KafkaPublisherConfig::new(brokers)
        .with_topic_prefix("rust-wing-test")
        .with_consumer_group_prefix("rust-wing-test");
    verify_distributed_transport(transport.into()).await;
}
