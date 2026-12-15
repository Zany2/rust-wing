use thiserror::Error;

use crate::manager::DeliveryReport;

// Recoverable runtime errors 可恢复的运行时错误
#[derive(Debug, Error)]
pub enum RustWingError {
    // Invalid WebSocket payload semantics 非法 WebSocket 负载语义
    #[error("invalid frame: {0}")]
    InvalidFrame(&'static str),
    // Built-in protocol version is unsupported 内置协议版本不受支持
    #[error("unsupported protocol version: {0}")]
    UnsupportedProtocolVersion(u16),
    // Reject work beyond the configured resource budget 拒绝超出配置资源预算的工作
    #[error("resource capacity exceeded: {0}")]
    CapacityExceeded(&'static str),
    // Payload exceeds the shared transport limit 负载超过共用的传输限制
    #[error("message payload exceeds {limit} bytes")]
    MessageTooLarge { limit: usize },
    // Inbound traffic exhausted its per-session tokens 入站流量耗尽每会话令牌
    #[error("inbound rate limit exceeded")]
    RateLimited,
    // An operation exceeded its bounded waiting period 操作超过有界等待期限
    #[error("{0} timed out")]
    Timeout(&'static str),
    // Runtime lifecycle does not currently allow the requested operation 当前运行时生命周期不允许执行所请求操作
    #[error("runtime is not ready: {0}")]
    RuntimeNotReady(String),
    // Session queue cannot accept more frames 会话队列无法接收更多帧
    #[error("session write queue is full")]
    QueueFull,
    // Session has already been closed 会话已经关闭
    #[error("session is closed")]
    SessionClosed,
    // Requested session does not exist 请求的会话不存在
    #[error("session not found")]
    SessionNotFound,
    // Cluster subsystem failed 集群子系统失败
    #[error("cluster transport error: {0}")]
    Cluster(String),
    // Routing failed after local queues accepted the frame; retrying may duplicate it 本地队列接受帧后路由失败，重试可能重复投递
    #[error("partial delivery: {source}")]
    PartialDelivery {
        // Confirmed progress before the error, not client acknowledgements 错误前已确认的进度，不代表客户端确认
        report: DeliveryReport,
        // Original routing error with its type and context 原始路由错误及其类型和上下文
        #[source]
        source: Box<RustWingError>,
    },
    // Configuration contains an invalid value 配置包含无效值
    #[error("invalid configuration: {0}")]
    InvalidConfig(String),
    // Selected backend is known but unavailable 已选择的后端已知但当前不可用
    #[error("cluster backend is not available yet: {0}")]
    BackendUnavailable(String),
    // JSON serialization failed JSON 序列化失败
    #[error("serialization failed: {0}")]
    Serialization(#[from] serde_json::Error),
}

impl RustWingError {
    // Stable log categories never include backend addresses or business error text 稳定日志类别不包含后端地址或业务错误文本
    pub(crate) fn kind(&self) -> &'static str {
        match self {
            Self::InvalidFrame(_) => "invalid_frame",
            Self::UnsupportedProtocolVersion(_) => "unsupported_protocol_version",
            Self::CapacityExceeded(_) => "capacity_exceeded",
            Self::MessageTooLarge { .. } => "message_too_large",
            Self::RateLimited => "rate_limited",
            Self::Timeout(_) => "timeout",
            Self::RuntimeNotReady(_) => "runtime_not_ready",
            Self::QueueFull => "queue_full",
            Self::SessionClosed => "session_closed",
            Self::SessionNotFound => "session_not_found",
            Self::Cluster(_) => "cluster",
            Self::PartialDelivery { .. } => "partial_delivery",
            Self::InvalidConfig(_) => "invalid_config",
            Self::BackendUnavailable(_) => "backend_unavailable",
            Self::Serialization(_) => "serialization",
        }
    }

    // Preserve local progress without changing errors for zero accepted frames 保留本地进度，未接受任何帧时维持原错误
    pub(crate) fn with_local_delivery(self, local_sessions: usize) -> Self {
        if local_sessions == 0 {
            self
        } else {
            Self::PartialDelivery {
                report: DeliveryReport {
                    local_sessions,
                    remote_nodes: 0,
                    remote_failures: 0,
                },
                source: Box::new(self),
            }
        }
    }
}

// Crate-wide result alias crate 级结果别名
pub type Result<T> = std::result::Result<T, RustWingError>;
