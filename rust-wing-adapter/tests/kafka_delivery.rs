#![cfg(all(feature = "kafka", not(windows)))]

use std::time::Duration;

use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::mocking::MockCluster;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::{ClientConfig, Offset, TopicPartitionList};
use rust_wing_adapter::{
    ExternalMessage, ExternalMessageTarget, KafkaExternalMessageConsumerConfig,
    KafkaNodePublisherAdapter, KafkaNodeSubscriberAdapter, KafkaPublisherConfig,
    NodePublisherAdapter, NodeSubscriberAdapter, spawn_kafka_external_message_consumer,
};
use rust_wing_core::{ClusterEnvelope, NodeId, OutboundFrame, RustWing, RustWingConfig};

// Keep the mock alive, or use an explicitly configured dedicated broker 保持模拟集群存活，或使用显式配置的专用消息组件
struct TestBroker {
    brokers: String,
    _mock: Option<MockCluster>,
}

impl TestBroker {
    fn bootstrap_servers(&self) -> &str {
        &self.brokers
    }
}

async fn test_broker(topic: &str) -> TestBroker {
    if let Some(brokers) = std::env::var_os("RUST_WING_TEST_KAFKA_BROKERS") {
        let brokers = brokers
            .into_string()
            .expect("Kafka brokers must be valid Unicode");
        let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
            .set("bootstrap.servers", &brokers)
            .set("socket.timeout.ms", "5000")
            .create()
            .unwrap();
        let created = admin
            .create_topics(
                &[NewTopic::new(topic, 1, TopicReplication::Fixed(1))],
                &AdminOptions::new().operation_timeout(Some(Duration::from_secs(5))),
            )
            .await
            .unwrap();
        assert_eq!(created.len(), 1);
        assert!(
            created[0].is_ok(),
            "could not create test topic: {:?}",
            created[0]
        );
        TestBroker {
            brokers,
            _mock: None,
        }
    } else {
        let cluster = MockCluster::new(1).unwrap();
        cluster.create_topic(topic, 1, 1).unwrap();
        TestBroker {
            brokers: cluster.bootstrap_servers(),
            _mock: Some(cluster),
        }
    }
}

async fn publish(producer: &FutureProducer, topic: &str, payload: &[u8]) {
    producer
        .send(
            FutureRecord::<(), [u8]>::to(topic)
                .partition(0)
                .payload(payload),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
}

// Inspect broker checkpoints without blocking the async executor 不阻塞异步执行器地检查消息组件提交位置
async fn checkpoint(config: KafkaExternalMessageConsumerConfig) -> Offset {
    tokio::task::spawn_blocking(move || {
        let consumer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &config.brokers)
            .set("group.id", &config.group_id)
            .set("enable.auto.commit", "false")
            .create()
            .unwrap();
        let mut partitions = TopicPartitionList::new();
        partitions.add_partition(&config.topic, 0);
        consumer
            .committed_offsets(partitions, Duration::from_secs(5))
            .unwrap()
            .find_partition(&config.topic, 0)
            .unwrap()
            .offset()
    })
    .await
    .unwrap()
}

// A failed record blocks later records and is replayed by the same group after repair 失败记录阻止后续消费，修复后同组重启会重放
#[tokio::test]
async fn external_failure_preserves_offset_until_restart() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let topic = format!("rust-wing-test.external-delivery.{}", NodeId::generate());
        let cluster = test_broker(&topic).await;
        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .create()
            .unwrap();
        for (user, text) in [("alice", "first"), ("bob", "retry"), ("alice", "last")] {
            let payload = serde_json::to_vec(&ExternalMessage::text(
                ExternalMessageTarget::user(user),
                text,
            ))
            .unwrap();
            publish(&producer, &topic, &payload).await;
        }
        let wing = RustWing::new(RustWingConfig::default().with_maintenance_enabled(false));
        let mut alice = wing.accept_user("alice").await.unwrap();
        let config = KafkaExternalMessageConsumerConfig::new(
            cluster.bootstrap_servers(),
            "delivery-group",
            topic.clone(),
        );
        let handle = spawn_kafka_external_message_consumer(wing.clone(), config.clone()).unwrap();
        let stats = handle.stats();
        let error = handle.join().await.unwrap_err();
        assert!(error.to_string().contains("offset 1"), "{error}");
        assert_eq!(stats.snapshot().received, 2);
        assert_eq!(stats.snapshot().delivered, 1);
        assert_eq!(stats.snapshot().deliver_failed, 1);
        assert_eq!(alice.outbound.try_recv().unwrap().payload, b"first");
        assert!(alice.outbound.try_recv().is_err());
        assert_eq!(checkpoint(config.clone()).await, Offset::Offset(1));

        let mut bob = wing.accept_user("bob").await.unwrap();
        let handle = spawn_kafka_external_message_consumer(wing.clone(), config.clone()).unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(10), bob.outbound.recv())
                .await
                .unwrap()
                .unwrap()
                .payload,
            b"retry"
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(10), alice.outbound.recv())
                .await
                .unwrap()
                .unwrap()
                .payload,
            b"last"
        );
        tokio::time::timeout(Duration::from_secs(10), async {
            while checkpoint(config.clone()).await != Offset::Offset(3) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        assert!(alice.outbound.try_recv().is_err());
        assert!(bob.outbound.try_recv().is_err());
        drop(handle);
        wing.shutdown().await.unwrap();
    })
    .await
    .unwrap();
}

// An invalid first record must remain uncommitted even with no previous checkpoint 首条坏消息即使没有旧提交位置也必须保留
#[tokio::test]
async fn invalid_first_record_is_not_skipped_on_restart() {
    tokio::time::timeout(Duration::from_secs(45), async {
        let topic = format!("rust-wing-test.external-invalid.{}", NodeId::generate());
        let cluster = test_broker(&topic).await;
        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .create()
            .unwrap();
        publish(&producer, &topic, b"invalid json").await;
        let wing = RustWing::new(RustWingConfig::default().with_maintenance_enabled(false));
        let config = KafkaExternalMessageConsumerConfig::new(
            cluster.bootstrap_servers(),
            "invalid-group",
            topic.clone(),
        );
        for _ in 0..2 {
            let handle =
                spawn_kafka_external_message_consumer(wing.clone(), config.clone()).unwrap();
            let stats = handle.stats();
            let error = handle.join().await.unwrap_err();
            assert!(error.to_string().contains("offset 0"), "{error}");
            assert_eq!(stats.snapshot().decode_failed, 1);
            assert_eq!(stats.snapshot().received, 1);
            assert_eq!(checkpoint(config.clone()).await, Offset::Invalid);
        }
        wing.shutdown().await.unwrap();
    })
    .await
    .unwrap();
}

// Old user messages and Close frames must not reach a reused node's new sessions 旧用户消息和 Close 帧不能进入复用节点的新会话
#[tokio::test]
async fn reused_node_skips_previous_subscription_backlog() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let node = NodeId::generate();
        let topic_prefix = "rust-wing-test.history";
        let cluster = test_broker(&format!("{topic_prefix}.{node}")).await;
        let config =
            KafkaPublisherConfig::new(cluster.bootstrap_servers()).with_topic_prefix(topic_prefix);
        let publisher = KafkaNodePublisherAdapter::connect(config.clone()).unwrap();
        let adapter = KafkaNodeSubscriberAdapter::connect(config).unwrap();
        for text in ["first-runtime", "second-runtime"] {
            publisher
                .publish(
                    &node,
                    ClusterEnvelope::new(
                        Default::default(),
                        "alice".into(),
                        OutboundFrame::text("old"),
                    ),
                )
                .await
                .unwrap();
            publisher
                .publish(
                    &node,
                    ClusterEnvelope::new_for_broadcast_all(OutboundFrame::close("old close")),
                )
                .await
                .unwrap();
            let wing = RustWing::new(
                RustWingConfig::default()
                    .with_node_id(node.clone())
                    .with_maintenance_enabled(false),
            );
            let mut accepted = wing.accept_user("alice").await.unwrap();
            let subscriber = adapter.start_current_node(wing.clone()).await.unwrap();
            publisher
                .publish(
                    &node,
                    ClusterEnvelope::new(
                        Default::default(),
                        "alice".into(),
                        OutboundFrame::text(text),
                    ),
                )
                .await
                .unwrap();
            let frame = tokio::time::timeout(Duration::from_secs(10), accepted.outbound.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(frame, OutboundFrame::text(text));
            assert!(!accepted.session.is_closed());
            assert!(accepted.outbound.try_recv().is_err());
            wing.shutdown().await.unwrap();
            subscriber.shutdown().await.unwrap();
        }
    })
    .await
    .unwrap();
}
