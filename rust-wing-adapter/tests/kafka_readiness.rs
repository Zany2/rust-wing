#![cfg(all(feature = "kafka", not(windows)))]

use std::time::Duration;

use rdkafka::mocking::MockCluster;
use rust_wing_adapter::{
    KafkaNodePublisherAdapter, KafkaNodeSubscriberAdapter, KafkaPublisherConfig,
    NodePublisherAdapter, NodeSubscriberAdapter, NodeSubscriberStatus,
};
use rust_wing_core::{ClusterEnvelope, OutboundFrame, RustWing, RustWingConfig};

// A temporary native mock cluster tests idle assignment and recovery without an external broker 临时原生模拟集群无需外部消息组件即可验证空闲分配和恢复
#[tokio::test]
async fn idle_kafka_readiness_survives_broker_restart() {
    tokio::time::timeout(Duration::from_secs(45), async {
        let cluster = MockCluster::new(1).unwrap();
        let wing = RustWing::new(RustWingConfig::default().with_maintenance_enabled(false));
        let config = KafkaPublisherConfig::new(cluster.bootstrap_servers());
        cluster
            .create_topic(
                &format!("{}.{}", config.topic_prefix, wing.config().node_id),
                1,
                1,
            )
            .unwrap();
        let adapter = KafkaNodeSubscriberAdapter::connect(config.clone()).unwrap();
        let mut accepted = wing.accept_user("alice").await.unwrap();
        let subscriber = adapter.start_current_node(wing.clone()).await.unwrap();
        assert!(wing.is_ready());
        assert_eq!(subscriber.stats().messages_received_total, 0);
        cluster.broker_down(1).unwrap();
        tokio::time::timeout(Duration::from_secs(8), async {
            while wing.is_ready() || subscriber.status() != NodeSubscriberStatus::Reconnecting {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        assert!(wing.accept_user("blocked").await.is_err());
        cluster.broker_up(1).unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            while !wing.is_ready() || subscriber.status() != NodeSubscriberStatus::Running {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("idle consumer did not restore readiness without a message");
        assert_eq!(subscriber.stats().messages_received_total, 0);
        let publisher = KafkaNodePublisherAdapter::connect(config).unwrap();
        let frame = OutboundFrame::text("after idle recovery");
        publisher
            .publish(
                &wing.config().node_id,
                ClusterEnvelope::new_for_session(accepted.session.id().clone(), frame.clone()),
            )
            .await
            .unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), accepted.outbound.recv())
                .await
                .unwrap()
                .unwrap(),
            frame
        );
        wing.shutdown().await.unwrap();
        subscriber.shutdown().await.unwrap();
    })
    .await
    .unwrap();
}
