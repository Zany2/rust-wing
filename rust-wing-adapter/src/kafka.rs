use async_trait::async_trait;
use rust_wing_core::{NodeId, Result, RustWing, RustWingError};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::messaging::ExternalMessageConsumerStats;
use crate::{
    ManagedNodeSubscriber, NodeSubscriberAdapter, NodeSubscriberStats, NodeSubscriberStatsSnapshot,
    NodeSubscriberStatus,
};

#[cfg(any(not(windows), test))]
mod delivery;
#[cfg(any(not(windows), test))]
mod readiness;

// Bound checked subscription setup while broker assignment is pending 等待消息组件分配分区时限制校验式订阅启动时间
const KAFKA_STARTUP_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);

async fn wait_for_readiness(
    status: &mut watch::Receiver<NodeSubscriberStatus>,
    timeout: std::time::Duration,
) -> Result<()> {
    tokio::time::timeout(timeout, async {
        loop {
            let current = status.borrow_and_update().clone();
            match current {
                NodeSubscriberStatus::Running => return Ok(()),
                NodeSubscriberStatus::Failed(error) => return Err(RustWingError::Cluster(error)),
                NodeSubscriberStatus::Stopped => {
                    return Err(RustWingError::Cluster(
                        "kafka subscriber stopped during startup".into(),
                    ));
                }
                NodeSubscriberStatus::Starting | NodeSubscriberStatus::Reconnecting => {}
            }
            status.changed().await.map_err(|_| {
                RustWingError::Cluster("kafka subscriber ended during startup".into())
            })?;
        }
    })
    .await
    .map_err(|_| RustWingError::Timeout("kafka subscriber startup"))?
}

// Kafka node message transport configuration Kafka 节点消息传输配置
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KafkaPublisherConfig {
    // Comma-separated Kafka bootstrap servers, for example 127.0.0.1:9092,127.0.0.2:9092 Kafka 启动服务器地址，多个地址使用逗号分隔
    pub brokers: String,
    // Topic prefix shared by all node topics 所有节点主题的统一前缀
    pub topic_prefix: String,
    // Consumer group prefix shared by node subscribers 节点订阅器的统一消费组前缀
    pub consumer_group_prefix: String,
}

// Running Kafka node subscriber handle 正在运行的 Kafka 节点订阅句柄
pub struct KafkaNodeSubscriberHandle {
    // Stop signal sent to the subscriber task 发送给订阅任务的停止信号
    stop: watch::Sender<bool>,
    // Background subscriber task 后台订阅任务
    task: JoinHandle<Result<()>>,
    // Latest subscriber lifecycle state 最新订阅器生命周期状态
    status: watch::Receiver<NodeSubscriberStatus>,
    // Shared subscriber counters 共享的订阅器计数器
    stats: NodeSubscriberStats,
}

// Kafka external message consumer configuration Kafka 外部消息消费者配置
#[derive(Debug, Clone)]
pub struct KafkaExternalMessageConsumerConfig {
    // Comma-separated Kafka bootstrap servers, for example 127.0.0.1:9092,127.0.0.2:9092 Kafka 启动服务器地址，多个地址使用逗号分隔
    pub brokers: String,
    // Kafka consumer group id Kafka 消费组标识
    pub group_id: String,
    // Kafka topic that carries ExternalMessage JSON 承载 ExternalMessage JSON 的 Kafka topic
    pub topic: String,
}

// Running Kafka external message consumer handle 正在运行的 Kafka 外部消息消费者句柄
pub struct KafkaExternalMessageConsumerHandle {
    // Shared consumer counters 共享消费计数器
    stats: ExternalMessageConsumerStats,
    // Background task that owns the Kafka stream 持有 Kafka 流的后台任务
    task: Option<JoinHandle<Result<()>>>,
}

impl KafkaPublisherConfig {
    // Create Kafka node message transport configuration 创建 Kafka 节点消息传输配置
    pub fn new(brokers: impl Into<String>) -> Self {
        Self {
            brokers: brokers.into(),
            topic_prefix: "rust-wing-node".into(),
            consumer_group_prefix: "rust-wing-node".into(),
        }
    }

    // Override the node topic prefix 覆盖节点主题前缀
    pub fn with_topic_prefix(mut self, topic_prefix: impl Into<String>) -> Self {
        self.topic_prefix = topic_prefix.into();
        self
    }

    // Override the node consumer group prefix 覆盖节点消费组前缀
    pub fn with_consumer_group_prefix(mut self, consumer_group_prefix: impl Into<String>) -> Self {
        self.consumer_group_prefix = consumer_group_prefix.into();
        self
    }

    // Validate required Kafka node transport configuration 校验必填 Kafka 节点传输配置
    pub fn validate(&self) -> Result<()> {
        if self.brokers.trim().is_empty() {
            return Err(RustWingError::InvalidConfig(
                "kafka publisher brokers cannot be empty".into(),
            ));
        }
        validate_kafka_name(&self.topic_prefix, "kafka publisher topic_prefix")?;
        validate_kafka_name(
            &self.consumer_group_prefix,
            "kafka publisher consumer_group_prefix",
        )
    }
}

impl KafkaNodeSubscriberHandle {
    // Return the latest subscriber lifecycle state 返回最新的订阅器生命周期状态
    pub fn status(&self) -> NodeSubscriberStatus {
        self.status.borrow().clone()
    }

    // Return a point-in-time subscriber counter snapshot 返回订阅器计数器的时间点快照
    pub fn stats(&self) -> NodeSubscriberStatsSnapshot {
        self.stats.snapshot()
    }

    // Ask the subscriber task to stop and wait for it 请求订阅任务停止并等待结束
    pub async fn shutdown(mut self) -> Result<()> {
        let _ = self.stop.send(true);
        tokio::time::timeout(std::time::Duration::from_secs(10), &mut self.task)
            .await
            .map_err(|_| RustWingError::Timeout("node subscriber shutdown"))?
            .map_err(|error| RustWingError::Cluster(format!("kafka subscriber task: {error}")))?
    }

    // Wait for the subscriber task to finish without sending a stop signal 等待订阅任务自行结束且不发送停止信号
    pub async fn join(mut self) -> Result<()> {
        (&mut self.task)
            .await
            .map_err(|error| RustWingError::Cluster(format!("kafka subscriber task: {error}")))?
    }
}

// Dropping or cancelling shutdown must not detach the subscriber task 释放句柄或取消关闭不得遗留订阅任务
impl Drop for KafkaNodeSubscriberHandle {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl KafkaExternalMessageConsumerConfig {
    // Create a Kafka external message consumer configuration 创建 Kafka 外部消息消费者配置
    pub fn new(
        brokers: impl Into<String>,
        group_id: impl Into<String>,
        topic: impl Into<String>,
    ) -> Self {
        Self {
            brokers: brokers.into(),
            group_id: group_id.into(),
            topic: topic.into(),
        }
    }
}

impl KafkaExternalMessageConsumerHandle {
    // Borrow the shared consumer counters 借用共享消费计数器
    pub fn stats(&self) -> ExternalMessageConsumerStats {
        self.stats.clone()
    }

    // Stop the background consumer task 停止后台消费者任务
    pub fn stop(&self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }

    // Observe delivery and commit failures; cancelling this wait also aborts consumption 观察投递和提交错误，取消等待也会终止消费
    pub async fn join(mut self) -> Result<()> {
        match self.task.as_mut() {
            Some(task) => task.await.map_err(|error| {
                RustWingError::Cluster(format!("kafka external consumer task: {error}"))
            })?,
            None => Ok(()),
        }
    }
}

impl Drop for KafkaExternalMessageConsumerHandle {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

#[cfg(not(windows))]
mod platform {
    use std::sync::Arc;
    use std::time::Duration;

    use crate::subscriber::NodeSubscriberState;
    use async_trait::async_trait;
    use futures_util::StreamExt;
    use rdkafka::ClientConfig;
    use rdkafka::Message;
    use rdkafka::client::ClientContext;
    use rdkafka::consumer::{
        BaseConsumer, CommitMode, Consumer, ConsumerContext, Rebalance, StreamConsumer,
    };
    use rdkafka::error::KafkaError;
    use rdkafka::producer::{FutureProducer, FutureRecord};
    use rdkafka::util::Timeout;
    use rdkafka::{Offset, TopicPartitionList};
    use rust_wing_core::{ClusterEnvelope, NodeId, Result, RustWing, RustWingError};
    use tokio::sync::watch;

    use super::{
        KafkaExternalMessageConsumerConfig, KafkaExternalMessageConsumerHandle,
        KafkaNodeSubscriberHandle, KafkaPublisherConfig, kafka_node_consumer_group,
        kafka_node_topic,
    };
    use crate::messaging::ExternalMessageConsumerStats;
    use crate::{NodePublisherAdapter, NodeSubscriberStats, NodeSubscriberStatus};

    // Native callbacks also report idle connection recovery 原生回调也会报告空闲连接恢复
    struct KafkaConsumerContext {
        state: Arc<NodeSubscriberState>,
        stats: NodeSubscriberStats,
    }

    impl ClientContext for KafkaConsumerContext {
        fn stats_raw(&self, statistics: &[u8]) {
            self.state.send(if super::readiness::is_ready(statistics) {
                NodeSubscriberStatus::Running
            } else {
                NodeSubscriberStatus::Reconnecting
            });
        }

        fn error(&self, _error: KafkaError, _reason: &str) {
            self.stats.record_consume_failed();
            self.state.send(NodeSubscriberStatus::Reconnecting);
        }
    }

    impl ConsumerContext for KafkaConsumerContext {
        fn pre_rebalance(&self, _consumer: &BaseConsumer<Self>, _rebalance: &Rebalance<'_>) {
            self.state.send(NodeSubscriberStatus::Reconnecting);
        }
    }

    // Kafka-backed node publisher adapter Kafka 节点消息发布适配器
    #[derive(Clone)]
    pub struct KafkaNodePublisherAdapter {
        // Shared asynchronous Kafka producer 共享 Kafka 异步生产者
        producer: FutureProducer,
        // Runtime publisher configuration 运行期发布配置
        config: KafkaPublisherConfig,
    }

    // Kafka-backed node subscriber adapter Kafka 节点消息订阅适配器
    #[derive(Clone)]
    pub struct KafkaNodeSubscriberAdapter {
        // Runtime subscriber configuration 运行期订阅配置
        config: KafkaPublisherConfig,
    }

    impl KafkaNodePublisherAdapter {
        // Create a Kafka node publisher 创建 Kafka 节点发布器
        pub fn connect(config: KafkaPublisherConfig) -> Result<Self> {
            config.validate()?;
            let producer = ClientConfig::new()
                .set("bootstrap.servers", &config.brokers)
                .set("message.timeout.ms", "5000")
                .create()
                .map_err(|error| kafka_error("create kafka node publisher", error))?;
            Ok(Self { producer, config })
        }

        // Borrow the effective Kafka publisher configuration 借用当前 Kafka 发布配置
        pub fn config(&self) -> &KafkaPublisherConfig {
            &self.config
        }
    }

    #[async_trait]
    impl NodePublisherAdapter for KafkaNodePublisherAdapter {
        // Publish one cluster envelope to the target node topic 发布集群信封到目标节点主题
        async fn publish(&self, node_id: &NodeId, envelope: ClusterEnvelope) -> Result<()> {
            let topic = kafka_node_topic(&self.config.topic_prefix, node_id)?;
            let payload = serde_json::to_vec(&envelope)?;
            let record = FutureRecord::<(), [u8]>::to(&topic).payload(payload.as_slice());
            self.producer
                .send(record, Timeout::After(Duration::from_secs(5)))
                .await
                .map(|_| ())
                .map_err(|(error, _)| kafka_error("publish kafka cluster envelope", error))
        }
    }

    impl KafkaNodeSubscriberAdapter {
        // Create a Kafka node subscriber 创建 Kafka 节点订阅器
        pub fn connect(config: KafkaPublisherConfig) -> Result<Self> {
            config.validate()?;
            Ok(Self { config })
        }

        // Borrow the effective Kafka subscriber configuration 借用当前 Kafka 订阅配置
        pub fn config(&self) -> &KafkaPublisherConfig {
            &self.config
        }

        // Consume messages for the manager's configured node 消费管理器当前节点的消息
        pub async fn run_current_node(&self, wing: RustWing) -> Result<()> {
            self.run_for_node(wing.config().node_id.clone(), wing).await
        }

        // Consume messages for one node until the consumer stream ends 为指定节点持续消费消息直到消费流结束
        pub async fn run_for_node(&self, node_id: NodeId, wing: RustWing) -> Result<()> {
            let (_stop_tx, stop_rx) = watch::channel(false);
            self.run_for_node_until_stop(node_id, wing, stop_rx).await
        }

        // Start a managed subscriber task for the manager's configured node 为管理器当前节点启动托管订阅任务
        pub fn spawn_current_node(&self, wing: RustWing) -> Result<KafkaNodeSubscriberHandle> {
            self.spawn_for_node(wing.config().node_id.clone(), wing)
        }

        // Start a managed subscriber task for one node 为指定节点启动托管订阅任务
        pub fn spawn_for_node(
            &self,
            node_id: NodeId,
            wing: RustWing,
        ) -> Result<KafkaNodeSubscriberHandle> {
            wing.set_node_subscriber_ready(false);
            let (stop, stop_rx) = watch::channel(false);
            let (status_tx, status) =
                NodeSubscriberState::channel(&wing, NodeSubscriberStatus::Starting);
            let status_tx = Arc::new(status_tx);
            let stats = NodeSubscriberStats::default();
            let consumer = self.consumer_for_node(&node_id, status_tx.clone(), stats.clone())?;
            let task = tokio::spawn(consume_node_topic(
                consumer,
                wing,
                stop_rx,
                status_tx,
                stats.clone(),
            ));
            Ok(KafkaNodeSubscriberHandle {
                stop,
                task,
                status,
                stats,
            })
        }

        // Consume messages until the consumer stream ends or a stop signal arrives 消费消息直到消费流结束或收到停止信号
        async fn run_for_node_until_stop(
            &self,
            node_id: NodeId,
            wing: RustWing,
            stop_rx: watch::Receiver<bool>,
        ) -> Result<()> {
            wing.set_node_subscriber_ready(false);
            let (status_tx, _status_rx) =
                NodeSubscriberState::channel(&wing, NodeSubscriberStatus::Starting);
            let status_tx = Arc::new(status_tx);
            let stats = NodeSubscriberStats::default();
            let consumer = self.consumer_for_node(&node_id, status_tx.clone(), stats.clone())?;
            consume_node_topic(consumer, wing, stop_rx, status_tx, stats).await
        }

        // Create a consumer dedicated to one node topic 创建专用于单个节点主题的消费者
        fn consumer_for_node(
            &self,
            node_id: &NodeId,
            state: Arc<NodeSubscriberState>,
            stats: NodeSubscriberStats,
        ) -> Result<StreamConsumer<KafkaConsumerContext>> {
            let topic = kafka_node_topic(&self.config.topic_prefix, node_id)?;
            let group = kafka_node_consumer_group(&self.config.consumer_group_prefix, node_id)?;
            let consumer: StreamConsumer<KafkaConsumerContext> = ClientConfig::new()
                .set("bootstrap.servers", &self.config.brokers)
                .set("group.id", group)
                .set("enable.partition.eof", "false")
                // Node topics are live transport, not an offline mailbox 节点主题是实时通道，不是离线信箱
                .set("enable.auto.commit", "false")
                .set("enable.auto.offset.store", "false")
                .set("auto.offset.reset", "latest")
                .set("allow.auto.create.topics", "true")
                .set("statistics.interval.ms", "1000")
                .create_with_context(KafkaConsumerContext { state, stats })
                .map_err(|error| kafka_error("create kafka node subscriber", error))?;
            consumer
                .subscribe(&[&topic])
                .map_err(|error| kafka_error("subscribe kafka node topic", error))?;
            Ok(consumer)
        }
    }

    // Consume Kafka cluster envelopes for one local node 消费当前节点的 Kafka 集群信封
    async fn consume_node_topic(
        consumer: StreamConsumer<KafkaConsumerContext>,
        wing: RustWing,
        mut stop_rx: watch::Receiver<bool>,
        status: Arc<NodeSubscriberState>,
        stats: NodeSubscriberStats,
    ) -> Result<()> {
        let mut stream = consumer.stream();
        loop {
            tokio::select! {
                message = stream.next() => {
                    let Some(message) = message else {
                        stats.record_consume_failed();
                        let error = RustWingError::Cluster("kafka node consumer stream ended".into());
                        status.send(NodeSubscriberStatus::Failed(error.to_string()));
                        return Err(error);
                    };
                    let message = match message {
                        Ok(message) => message,
                        Err(_) => {
                            stats.record_consume_failed();
                            status.send(NodeSubscriberStatus::Reconnecting);
                            continue;
                        }
                    };
                    stats.record_received();
                    let payload = match message.payload() {
                        Some(payload) => payload,
                        None => {
                            stats.record_decode_failed();
                            continue;
                        }
                    };
                    let envelope = match serde_json::from_slice::<ClusterEnvelope>(payload) {
                        Ok(envelope) => envelope,
                        Err(_) => {
                            stats.record_decode_failed();
                            continue;
                        }
                    };
                    if wing.handle_cluster_envelope_async(envelope).await.is_err() {
                        stats.record_delivery_failed();
                    }
                }
                changed = stop_rx.changed() => {
                    if changed.is_err() || *stop_rx.borrow() {
                        status.send(NodeSubscriberStatus::Stopped);
                        return Ok(());
                    }
                }
            }
        }
    }

    // Spawn a Kafka consumer that delivers ExternalMessage JSON through RustWing 启动通过 RustWing 投递 ExternalMessage JSON 的 Kafka 消费者
    pub fn spawn_kafka_external_message_consumer(
        wing: RustWing,
        config: KafkaExternalMessageConsumerConfig,
    ) -> Result<KafkaExternalMessageConsumerHandle> {
        let consumer: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", &config.brokers)
            .set("group.id", &config.group_id)
            .set("enable.partition.eof", "false")
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            // A failed first record has no committed offset on restart 首条失败记录在重启时没有已提交 offset
            .set("auto.offset.reset", "earliest")
            .set("socket.timeout.ms", "5000")
            .create()
            .map_err(|error| RustWingError::Cluster(error.to_string()))?;
        consumer
            .subscribe(&[&config.topic])
            .map_err(|error| RustWingError::Cluster(error.to_string()))?;
        let consumer = Arc::new(consumer);

        let stats = ExternalMessageConsumerStats::default();
        let task_stats = stats.clone();
        let task = tokio::spawn(async move {
            let mut stream = consumer.stream();
            while let Some(message) = stream.next().await {
                let message = message
                    .map_err(|error| kafka_error("consume kafka external message", error))?;
                let topic = message.topic().to_owned();
                let partition = message.partition();
                let offset = message.offset();
                let committing = consumer.clone();
                let commit_topic = topic.clone();
                super::delivery::process_external_record(
                    &wing,
                    &task_stats,
                    message.payload(),
                    || async move {
                        // Confirm this exact record off the async executor; never commit prefetched offsets 在异步执行器外确认精确记录，绝不提交预取位置
                        tokio::task::spawn_blocking(move || {
                            let mut offsets = TopicPartitionList::new();
                            offsets
                                .add_partition_offset(
                                    &commit_topic,
                                    partition,
                                    Offset::Offset(offset + 1),
                                )
                                .map_err(|error| kafka_error("build kafka commit offset", error))?;
                            committing
                                .commit(&offsets, CommitMode::Sync)
                                .map_err(|error| {
                                    kafka_error("commit kafka external message", error)
                                })
                        })
                        .await
                        .map_err(|error| kafka_error("kafka external commit task", error))?
                    },
                )
                .await
                .map_err(|error| {
                    kafka_error(
                        &format!("kafka external message {topic}[{partition}] offset {offset}"),
                        error,
                    )
                })?;
            }
            Err(RustWingError::Cluster(
                "kafka external consumer stream ended".into(),
            ))
        });

        Ok(KafkaExternalMessageConsumerHandle {
            stats,
            task: Some(task),
        })
    }

    // Convert Kafka errors into the core error type 将 Kafka 错误转换为核心错误类型
    fn kafka_error(action: &str, error: impl std::fmt::Display) -> RustWingError {
        RustWingError::Cluster(format!("{action}: {error}"))
    }
}

#[cfg(windows)]
mod platform {
    use async_trait::async_trait;
    use rust_wing_core::{ClusterEnvelope, NodeId, Result, RustWing, RustWingError};

    use super::{
        KafkaExternalMessageConsumerConfig, KafkaExternalMessageConsumerHandle,
        KafkaNodeSubscriberHandle, KafkaPublisherConfig,
    };
    use crate::NodePublisherAdapter;
    use crate::messaging::ExternalMessageConsumerStats;

    // Unsupported Kafka node publisher placeholder on Windows Windows 上不可用的 Kafka 节点发布器占位类型
    #[derive(Clone)]
    pub struct KafkaNodePublisherAdapter;

    // Unsupported Kafka node subscriber placeholder on Windows Windows 上不可用的 Kafka 节点订阅器占位类型
    #[derive(Clone)]
    pub struct KafkaNodeSubscriberAdapter;

    impl KafkaNodePublisherAdapter {
        // Return a clear unsupported error on Windows builds 当前 Windows 构建返回明确的不可用错误
        pub fn connect(_config: KafkaPublisherConfig) -> Result<Self> {
            Err(RustWingError::BackendUnavailable("kafka".into()))
        }
    }

    #[async_trait]
    impl NodePublisherAdapter for KafkaNodePublisherAdapter {
        // Return a clear unsupported error on Windows builds 当前 Windows 构建返回明确的不可用错误
        async fn publish(&self, _node_id: &NodeId, _envelope: ClusterEnvelope) -> Result<()> {
            Err(RustWingError::BackendUnavailable("kafka".into()))
        }
    }

    impl KafkaNodeSubscriberAdapter {
        // Return a clear unsupported error on Windows builds 当前 Windows 构建返回明确的不可用错误
        pub fn connect(_config: KafkaPublisherConfig) -> Result<Self> {
            Err(RustWingError::BackendUnavailable("kafka".into()))
        }

        // Return a clear unsupported error on Windows builds 当前 Windows 构建返回明确的不可用错误
        pub async fn run_current_node(&self, _wing: RustWing) -> Result<()> {
            Err(RustWingError::BackendUnavailable("kafka".into()))
        }

        // Return a clear unsupported error on Windows builds 当前 Windows 构建返回明确的不可用错误
        pub async fn run_for_node(&self, _node_id: NodeId, _wing: RustWing) -> Result<()> {
            Err(RustWingError::BackendUnavailable("kafka".into()))
        }

        // Return a clear unsupported error on Windows builds 当前 Windows 构建返回明确的不可用错误
        pub fn spawn_current_node(&self, _wing: RustWing) -> Result<KafkaNodeSubscriberHandle> {
            Err(RustWingError::BackendUnavailable("kafka".into()))
        }

        // Return a clear unsupported error on Windows builds 当前 Windows 构建返回明确的不可用错误
        pub fn spawn_for_node(
            &self,
            _node_id: NodeId,
            _wing: RustWing,
        ) -> Result<KafkaNodeSubscriberHandle> {
            Err(RustWingError::BackendUnavailable("kafka".into()))
        }
    }

    // Return a clear unsupported error on Windows builds 当前 Windows 构建返回明确的不可用错误
    pub fn spawn_kafka_external_message_consumer(
        _wing: RustWing,
        _config: KafkaExternalMessageConsumerConfig,
    ) -> Result<KafkaExternalMessageConsumerHandle> {
        Err(RustWingError::BackendUnavailable("kafka".into()))
    }

    // Build an inert handle for documentation tests 为文档测试保留惰性句柄构造
    #[allow(dead_code)]
    fn inert_handle() -> KafkaExternalMessageConsumerHandle {
        KafkaExternalMessageConsumerHandle {
            stats: ExternalMessageConsumerStats::default(),
            task: None,
        }
    }
}

pub use platform::{
    KafkaNodePublisherAdapter, KafkaNodeSubscriberAdapter, spawn_kafka_external_message_consumer,
};

#[async_trait]
impl NodeSubscriberAdapter for KafkaNodeSubscriberAdapter {
    async fn start_for_node(
        &self,
        node_id: NodeId,
        wing: RustWing,
    ) -> Result<Box<dyn ManagedNodeSubscriber>> {
        let mut subscriber = self.spawn_for_node(node_id, wing)?;
        wait_for_readiness(&mut subscriber.status, KAFKA_STARTUP_TIMEOUT).await?;
        Ok(Box::new(subscriber) as Box<dyn ManagedNodeSubscriber>)
    }
}

#[async_trait]
impl ManagedNodeSubscriber for KafkaNodeSubscriberHandle {
    fn status(&self) -> NodeSubscriberStatus {
        KafkaNodeSubscriberHandle::status(self)
    }

    fn stats(&self) -> NodeSubscriberStatsSnapshot {
        KafkaNodeSubscriberHandle::stats(self)
    }

    async fn shutdown(self: Box<Self>) -> Result<()> {
        KafkaNodeSubscriberHandle::shutdown(*self).await
    }
}

// Build the exact Kafka topic for one node 构建单个节点的精确 Kafka 主题
#[cfg(any(not(windows), test))]
fn kafka_node_topic(topic_prefix: &str, node_id: &NodeId) -> Result<String> {
    kafka_scoped_name(topic_prefix, node_id, "kafka node topic")
}

// Build the exact Kafka consumer group for one node 构建单个节点的精确 Kafka 消费组
#[cfg(any(not(windows), test))]
fn kafka_node_consumer_group(group_prefix: &str, node_id: &NodeId) -> Result<String> {
    let prefix = kafka_scoped_name(group_prefix, node_id, "kafka node consumer group")?;
    // Each subscription starts at the tail instead of resuming a previous runtime 每次订阅从末尾开始，不恢复旧运行实例的消费位置
    kafka_scoped_name(&prefix, &NodeId::generate(), "kafka node consumer group")
}

// Build and validate one node-scoped Kafka resource name 构建并校验节点级 Kafka 资源名称
#[cfg(any(not(windows), test))]
fn kafka_scoped_name(prefix: &str, node_id: &NodeId, name: &str) -> Result<String> {
    validate_kafka_name(prefix, name)?;
    validate_kafka_name(node_id.as_str(), "kafka node_id")?;
    let value = format!("{prefix}.{}", node_id.as_str());
    if value.len() > 249 {
        return Err(RustWingError::InvalidConfig(format!(
            "{name} cannot exceed 249 bytes"
        )));
    }
    Ok(value)
}

// Validate one Kafka topic-compatible name 校验 Kafka 主题兼容名称
fn validate_kafka_name(value: &str, name: &str) -> Result<()> {
    if value.is_empty()
        || value.len() > 249
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
    {
        return Err(RustWingError::InvalidConfig(format!(
            "{name} must use only ASCII letters, digits, '.', '_' or '-'"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{KafkaPublisherConfig, kafka_node_consumer_group, kafka_node_topic};
    use rust_wing_core::NodeId;

    // Kafka node resources are scoped by node id Kafka 节点资源会按节点标识隔离
    #[test]
    fn node_topic_and_group_include_node_id() {
        let node_id = NodeId::from("node-a");
        assert_eq!(
            kafka_node_topic("rust-wing-node", &node_id).unwrap(),
            "rust-wing-node.node-a"
        );
        let first = kafka_node_consumer_group("rust-wing-node", &node_id).unwrap();
        let second = kafka_node_consumer_group("rust-wing-node", &node_id).unwrap();
        assert!(first.starts_with("rust-wing-node.node-a."));
        assert_ne!(first, second);
    }

    // Kafka node transport rejects invalid topic prefixes Kafka 节点传输拒绝非法主题前缀
    #[test]
    fn publisher_config_rejects_invalid_topic_prefix() {
        let config = KafkaPublisherConfig::new("127.0.0.1:9092").with_topic_prefix("rust wing");
        assert!(config.validate().is_err());
    }

    // External consumer failures are observable rather than detached 外部消费者错误可被观察，不会成为脱离管理的任务
    #[tokio::test]
    async fn external_consumer_join_reports_failure() {
        let handle = super::KafkaExternalMessageConsumerHandle {
            stats: Default::default(),
            task: Some(tokio::spawn(async {
                Err(rust_wing_core::RustWingError::BackendUnavailable(
                    "kafka commit".into(),
                ))
            })),
        };
        assert!(matches!(
            handle.join().await,
            Err(rust_wing_core::RustWingError::BackendUnavailable(_))
        ));
    }

    // Handle drop and cancellation of join must both stop the worker 释放句柄与取消 join 均必须停止工作任务
    #[tokio::test]
    async fn external_consumer_drop_and_cancelled_join_abort_worker() {
        struct NotifyDrop(tokio::sync::oneshot::Sender<()>);
        impl Drop for NotifyDrop {
            fn drop(&mut self) {
                let (replacement, _) = tokio::sync::oneshot::channel();
                let _ = std::mem::replace(&mut self.0, replacement).send(());
            }
        }
        for cancel_join in [false, true] {
            let (started, ready) = tokio::sync::oneshot::channel();
            let (stopped, done) = tokio::sync::oneshot::channel();
            let handle = super::KafkaExternalMessageConsumerHandle {
                stats: Default::default(),
                task: Some(tokio::spawn(async move {
                    let _notification = NotifyDrop(stopped);
                    let _ = started.send(());
                    std::future::pending::<rust_wing_core::Result<()>>().await
                })),
            };
            ready.await.unwrap();
            if cancel_join {
                let waiting = tokio::spawn(handle.join());
                tokio::task::yield_now().await;
                waiting.abort();
                let _ = waiting.await;
            } else {
                drop(handle);
            }
            tokio::time::timeout(std::time::Duration::from_secs(1), done)
                .await
                .unwrap()
                .unwrap();
        }
    }

    // Checked startup waits for assignment instead of reporting readiness immediately 校验式启动等待分配完成而不是立即报告就绪
    #[tokio::test]
    async fn checked_startup_waits_for_running_status() {
        let (status, mut receiver) =
            tokio::sync::watch::channel(crate::NodeSubscriberStatus::Starting);
        let update = tokio::spawn(async move {
            status.send_replace(crate::NodeSubscriberStatus::Reconnecting);
            tokio::task::yield_now().await;
            status.send_replace(crate::NodeSubscriberStatus::Running);
        });
        super::wait_for_readiness(&mut receiver, std::time::Duration::from_secs(1))
            .await
            .unwrap();
        update.await.unwrap();
    }

    // Missing assignment and a dead worker both produce bounded startup errors 无分配及任务结束均会产生有界启动错误
    #[tokio::test]
    async fn checked_startup_rejects_timeout_and_terminal_statuses() {
        let (status, mut receiver) =
            tokio::sync::watch::channel(crate::NodeSubscriberStatus::Starting);
        assert!(matches!(
            super::wait_for_readiness(&mut receiver, std::time::Duration::from_millis(10)).await,
            Err(rust_wing_core::RustWingError::Timeout(
                "kafka subscriber startup"
            ))
        ));
        status.send_replace(crate::NodeSubscriberStatus::Failed("worker failed".into()));
        assert!(
            super::wait_for_readiness(&mut receiver, std::time::Duration::from_secs(1))
                .await
                .unwrap_err()
                .to_string()
                .contains("worker failed")
        );
        status.send_replace(crate::NodeSubscriberStatus::Stopped);
        assert!(
            super::wait_for_readiness(&mut receiver, std::time::Duration::from_secs(1))
                .await
                .is_err()
        );
        status.send_replace(crate::NodeSubscriberStatus::Starting);
        drop(status);
        assert!(
            super::wait_for_readiness(&mut receiver, std::time::Duration::from_secs(1))
                .await
                .is_err()
        );
    }
}
