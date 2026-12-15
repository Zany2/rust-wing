#![cfg(any(feature = "redis", feature = "nats", feature = "kafka"))]

use std::time::Duration;

#[cfg(any(feature = "redis", feature = "nats"))]
use rust_wing_adapter::NodeSubscriberStatus;
use rust_wing_adapter::{NodePublisherAdapter, NodeSubscriberAdapter};
use rust_wing_core::{AcceptedSession, ClusterEnvelope, OutboundFrame, RustWing, RustWingConfig};

const DEADLINE: Duration = Duration::from_secs(60);

// Unique node ids isolate subjects, channels, topics, and groups for each test 每项测试使用独立节点标识隔离主题、频道与消费组
fn test_wing() -> RustWing {
    RustWing::new(RustWingConfig::default().with_maintenance_enabled(false))
}

async fn send_and_receive(
    publisher: &impl NodePublisherAdapter,
    wing: &RustWing,
    accepted: &mut AcceptedSession,
    marker: &str,
) {
    let frame = OutboundFrame::text(marker);
    publisher
        .publish(
            &wing.config().node_id,
            ClusterEnvelope::new_for_session(accepted.session.id().clone(), frame.clone()),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(15), async {
        // Match this probe independently of unrelated in-flight frames 将当前探测与无关的在途帧区分
        loop {
            let received = accepted
                .outbound
                .recv()
                .await
                .expect("session queue closed");
            if received == frame {
                break;
            }
        }
    })
    .await
    .expect("broker did not deliver the marker");
}

// Only sever this test's forwarded sockets; never stop the broker or other clients 仅断开本测试转发的 socket，不停止消息组件或其他客户端
#[cfg(any(feature = "redis", feature = "nats"))]
struct FaultProxy {
    address: std::net::SocketAddr,
    online: tokio::sync::watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

#[cfg(any(feature = "redis", feature = "nats"))]
impl FaultProxy {
    async fn start(host: String, port: u16) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (online, state) = tokio::sync::watch::channel(true);
        let task = tokio::spawn(async move {
            let mut forwarding = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    incoming = listener.accept() => {
                        let Ok((mut downstream, _)) = incoming else { break; };
                        if !*state.borrow() { continue; }
                        let host = host.clone();
                        let mut state = state.clone();
                        // New sockets must start from the current recovery generation 新 socket 必须从当前恢复版本开始观察
                        if !*state.borrow_and_update() { continue; }
                        forwarding.spawn(async move {
                            let connected = tokio::select! {
                                connected = tokio::net::TcpStream::connect((host.as_str(), port)) => connected,
                                _ = state.changed() => return,
                            };
                            let Ok(mut upstream) = connected else { return; };
                            tokio::select! {
                                _ = tokio::io::copy_bidirectional(&mut downstream, &mut upstream) => {},
                                _ = state.changed() => {},
                            }
                        });
                    }
                    _ = forwarding.join_next(), if !forwarding.is_empty() => {}
                }
            }
        });
        Self {
            address,
            online,
            task,
        }
    }
}

#[cfg(any(feature = "redis", feature = "nats"))]
impl Drop for FaultProxy {
    fn drop(&mut self) {
        // Dropping the JoinSet inside the listener also aborts forwarded sockets 监听任务内的 JoinSet 释放时也会中止转发 socket
        self.task.abort();
    }
}

// Verify fault injection locally even when no real brokers are configured 未配置实际消息组件时也在本地验证故障注入
#[cfg(any(feature = "redis", feature = "nats"))]
#[tokio::test]
async fn fault_proxy_closes_connections_and_reopens() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    tokio::time::timeout(Duration::from_secs(5), async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let mut echo = tokio::task::JoinSet::new();
        echo.spawn(async move {
            for _ in 0..2 {
                let (mut socket, _) = listener.accept().await.unwrap();
                let (mut read, mut write) = socket.split();
                tokio::io::copy(&mut read, &mut write).await.unwrap();
            }
        });
        let proxy = FaultProxy::start(address.ip().to_string(), address.port()).await;
        let mut client = tokio::net::TcpStream::connect(proxy.address).await.unwrap();
        client.write_all(b"first").await.unwrap();
        let mut marker = [0; 5];
        client.read_exact(&mut marker).await.unwrap();
        assert_eq!(&marker, b"first");
        proxy.online.send_replace(false);
        assert_eq!(client.read(&mut marker).await.unwrap(), 0);
        proxy.online.send_replace(true);
        let mut client = tokio::net::TcpStream::connect(proxy.address).await.unwrap();
        client.write_all(b"again").await.unwrap();
        client.read_exact(&mut marker).await.unwrap();
        assert_eq!(&marker, b"again");
        drop(client);
        echo.join_next().await.unwrap().unwrap();
    })
    .await
    .unwrap();
}

#[cfg(any(feature = "redis", feature = "nats"))]
async fn verify_reconnect(
    publisher: impl NodePublisherAdapter,
    adapter: impl NodeSubscriberAdapter,
    proxy: &FaultProxy,
) {
    let wing = test_wing();
    let mut accepted = wing.accept_user("alice").await.unwrap();
    let subscriber = adapter.start_current_node(wing.clone()).await.unwrap();
    assert!(wing.is_ready());
    send_and_receive(&publisher, &wing, &mut accepted, "before outage").await;
    proxy.online.send_replace(false);
    tokio::time::timeout(Duration::from_secs(5), async {
        while subscriber.status() != NodeSubscriberStatus::Reconnecting || wing.is_ready() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("socket loss did not gate admission");
    assert!(wing.accept_user("blocked").await.is_err());
    proxy.online.send_replace(true);
    tokio::time::timeout(Duration::from_secs(10), async {
        while !wing.is_ready() || subscriber.status() != NodeSubscriberStatus::Running {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("subscriber did not recover");
    send_and_receive(&publisher, &wing, &mut accepted, "after recovery").await;
    wing.shutdown().await.unwrap();
    subscriber.shutdown().await.unwrap();
}

// Exercise Redis Pub/Sub reconnection against an existing standalone test Redis 在现有单节点测试 Redis 上验证 Pub/Sub 重连
#[cfg(feature = "redis")]
#[tokio::test]
#[ignore = "requires RUST_WING_TEST_REDIS_URL pointing to a standalone TCP test Redis"]
async fn redis_subscriber_recovers_after_socket_loss() {
    tokio::time::timeout(DEADLINE, async {
        use rust_wing_adapter::{
            RedisNodePublisherAdapter, RedisNodeSubscriberAdapter, RedisPublisherConfig,
        };
        let url = std::env::var("RUST_WING_TEST_REDIS_URL").expect("set RUST_WING_TEST_REDIS_URL");
        let mut forwarded = redis::parse_redis_url(&url).expect("invalid test Redis URL");
        assert_eq!(
            forwarded.scheme(),
            "redis",
            "proxy test requires plaintext TCP Redis"
        );
        let proxy = FaultProxy::start(
            forwarded.host_str().unwrap().to_owned(),
            forwarded.port().unwrap_or(6379),
        )
        .await;
        forwarded.set_host(Some("127.0.0.1")).unwrap();
        forwarded.set_port(Some(proxy.address.port())).unwrap();
        let prefix = rust_wing_core::NodeId::generate().to_string();
        let publisher = RedisNodePublisherAdapter::connect(
            RedisPublisherConfig::new(url).with_channel_prefix(&prefix),
        )
        .await
        .unwrap();
        let subscriber = RedisNodeSubscriberAdapter::connect(
            RedisPublisherConfig::new(forwarded.to_string()).with_channel_prefix(prefix),
        )
        .await
        .unwrap();
        verify_reconnect(publisher, subscriber, &proxy).await;
    })
    .await
    .unwrap();
}

// Standalone NATS avoids discovery paths that could bypass the test proxy 单节点 NATS 可避免服务发现绕过测试代理
#[cfg(feature = "nats")]
#[tokio::test]
#[ignore = "requires RUST_WING_TEST_NATS_URL pointing to a standalone TCP test NATS"]
async fn nats_subscriber_recovers_after_socket_loss() {
    tokio::time::timeout(DEADLINE, async {
        use rust_wing_adapter::{
            NatsNodePublisherAdapter, NatsNodeSubscriberAdapter, NatsPublisherConfig,
        };
        let url = std::env::var("RUST_WING_TEST_NATS_URL").expect("set RUST_WING_TEST_NATS_URL");
        let server: async_nats::ServerAddr = url.parse().expect("invalid test NATS URL");
        let proxy = FaultProxy::start(server.host().to_owned(), server.port()).await;
        let mut forwarded = server.into_inner();
        assert_eq!(
            forwarded.scheme(),
            "nats",
            "proxy test requires plaintext TCP NATS"
        );
        forwarded.set_host(Some("127.0.0.1")).unwrap();
        forwarded.set_port(Some(proxy.address.port())).unwrap();
        let prefix = rust_wing_core::NodeId::generate().to_string();
        let publisher = NatsNodePublisherAdapter::connect(
            NatsPublisherConfig::new(url).with_subject_prefix(&prefix),
        )
        .await
        .unwrap();
        let subscriber = NatsNodeSubscriberAdapter::connect(
            NatsPublisherConfig::new(forwarded.to_string()).with_subject_prefix(prefix),
        )
        .await
        .unwrap();
        verify_reconnect(publisher, subscriber, &proxy).await;
    })
    .await
    .unwrap();
}

// Kafka metadata can redirect sockets, so validate consumer restart against the real broker Kafka 元数据会重定向 socket，因此通过实际消息组件验证消费者重启
#[cfg(feature = "kafka")]
#[tokio::test]
#[ignore = "requires non-Windows and RUST_WING_TEST_KAFKA_BROKERS with topic auto-creation enabled"]
async fn kafka_subscriber_restarts_and_delivers() {
    tokio::time::timeout(DEADLINE, async {
        use rust_wing_adapter::{
            KafkaNodePublisherAdapter, KafkaNodeSubscriberAdapter, KafkaPublisherConfig,
        };
        assert!(!cfg!(windows), "Kafka runtime requires non-Windows");
        let brokers = std::env::var("RUST_WING_TEST_KAFKA_BROKERS")
            .expect("set RUST_WING_TEST_KAFKA_BROKERS");
        let wing = test_wing();
        let config = KafkaPublisherConfig::new(brokers)
            .with_topic_prefix("rust-wing-test")
            .with_consumer_group_prefix("rust-wing-test");
        let publisher = KafkaNodePublisherAdapter::connect(config.clone()).unwrap();
        let adapter = KafkaNodeSubscriberAdapter::connect(config).unwrap();
        let mut accepted = wing.accept_user("alice").await.unwrap();
        let subscriber = adapter.start_current_node(wing.clone()).await.unwrap();
        send_and_receive(&publisher, &wing, &mut accepted, "before restart").await;
        subscriber.shutdown().await.unwrap();
        assert!(!wing.is_ready());
        let subscriber = adapter.start_current_node(wing.clone()).await.unwrap();
        send_and_receive(&publisher, &wing, &mut accepted, "after restart").await;
        wing.shutdown().await.unwrap();
        subscriber.shutdown().await.unwrap();
    })
    .await
    .unwrap();
}

// Coordinate an optional disposable-container controller without changing manual runs 可选地协调临时容器控制器，不改变人工运行方式
#[cfg(feature = "kafka")]
async fn signal_kafka_test_phase(phase: &'static str) {
    if let Some(directory) = std::env::var_os("RUST_WING_TEST_KAFKA_CONTROL_DIR") {
        let path = std::path::PathBuf::from(directory).join(phase);
        tokio::task::spawn_blocking(move || std::fs::write(path, []))
            .await
            .unwrap()
            .unwrap();
    }
}

// Kafka metadata may redirect around a TCP proxy; stop the dedicated test broker Kafka 元数据可能绕过 TCP 代理，因此停止专用测试消息组件
#[cfg(feature = "kafka")]
#[tokio::test]
#[ignore = "requires non-Windows, RUST_WING_TEST_KAFKA_BROKERS, and manually stopping then restarting the dedicated broker"]
async fn kafka_subscriber_recovers_after_operator_outage() {
    tokio::time::timeout(Duration::from_secs(180), async {
        use rust_wing_adapter::{
            KafkaNodePublisherAdapter, KafkaNodeSubscriberAdapter, KafkaPublisherConfig,
        };
        assert!(!cfg!(windows), "Kafka runtime requires non-Windows");
        let brokers = std::env::var("RUST_WING_TEST_KAFKA_BROKERS")
            .expect("set RUST_WING_TEST_KAFKA_BROKERS");
        let wing = test_wing();
        let config = KafkaPublisherConfig::new(brokers)
            .with_topic_prefix("rust-wing-test")
            .with_consumer_group_prefix("rust-wing-test");
        let publisher = KafkaNodePublisherAdapter::connect(config.clone()).unwrap();
        let adapter = KafkaNodeSubscriberAdapter::connect(config).unwrap();
        let mut accepted = wing.accept_user("alice").await.unwrap();
        let subscriber = adapter.start_current_node(wing.clone()).await.unwrap();
        send_and_receive(&publisher, &wing, &mut accepted, "before outage").await;
        eprintln!("Stop the dedicated Kafka test broker now; wait for the restart prompt.");
        signal_kafka_test_phase("stop").await;
        tokio::time::timeout(Duration::from_secs(60), async {
            while subscriber.status() != rust_wing_adapter::NodeSubscriberStatus::Reconnecting
                || wing.is_ready()
            {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("broker outage did not gate admission");
        assert!(wing.accept_user("blocked").await.is_err());
        eprintln!("Restart the dedicated Kafka test broker now.");
        signal_kafka_test_phase("restart").await;
        // Recovery must work without using a business message as a readiness probe 恢复必须无需业务消息探测就绪
        tokio::time::timeout(Duration::from_secs(90), async {
            while !wing.is_ready()
                || subscriber.status() != rust_wing_adapter::NodeSubscriberStatus::Running
            {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("idle Kafka subscriber did not restore readiness");
        send_and_receive(&publisher, &wing, &mut accepted, "after broker recovery").await;
        assert!(wing.is_ready());
        wing.shutdown().await.unwrap();
        subscriber.shutdown().await.unwrap();
    })
    .await
    .unwrap();
}

// Validate leases, remote routing, and cleanup through two managed Redis nodes 通过两个托管 Redis 节点验证租约、远程路由和清理
#[cfg(feature = "redis")]
#[tokio::test]
#[ignore = "requires RUST_WING_TEST_REDIS_URL pointing to a test Redis"]
async fn redis_managed_nodes_route_and_release_leases() {
    tokio::time::timeout(DEADLINE, async {
        use rust_wing_adapter::{
            RedisPresenceConfig, RedisPublisherConfig, redis_rust_wing_from_parts,
        };
        let url = std::env::var("RUST_WING_TEST_REDIS_URL").expect("set RUST_WING_TEST_REDIS_URL");
        let prefix = rust_wing_core::NodeId::generate().to_string();
        let presence = RedisPresenceConfig::new(&url).with_key_prefix(&prefix);
        let publisher = RedisPublisherConfig::new(&url).with_channel_prefix(prefix);
        let config = RustWingConfig::default().with_maintenance_enabled(false);
        let first = redis_rust_wing_from_parts(config.clone(), presence.clone(), publisher.clone())
            .await
            .unwrap();
        let second_config = RustWingConfig::default().with_maintenance_enabled(false);
        let second =
            redis_rust_wing_from_parts(second_config.clone(), presence.clone(), publisher.clone())
                .await
                .unwrap();
        let mut accepted = second.wing().accept_user("alice").await.unwrap();
        let frame = OutboundFrame::text("remote delivery");
        let report = first
            .wing()
            .send_to_session(accepted.session.id(), frame.clone())
            .await
            .unwrap();
        assert_eq!(report.remote_nodes, 1);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), accepted.outbound.recv())
                .await
                .unwrap()
                .unwrap(),
            frame
        );
        assert_eq!(second.shutdown().await.unwrap(), 1);
        assert!(
            first
                .wing()
                .list_all_cluster_routes()
                .await
                .unwrap()
                .is_empty()
        );
        let replacement = redis_rust_wing_from_parts(second_config, presence, publisher)
            .await
            .unwrap();
        replacement.shutdown().await.unwrap();
        first.shutdown().await.unwrap();
    })
    .await
    .unwrap();
}
