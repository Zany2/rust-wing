use crate::{Result, RustWingError};

// Resource budgets are per node or per session, not distributed quotas 资源预算按节点或会话计量，不是分布式配额
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResourceLimits {
    // Open sessions plus admissions reserving a session slot 未关闭会话及预留会话槽位的接入数量
    pub max_connections: usize,
    // In-flight accept operations, including lock waits 进行中的接入操作数，包含等待锁的操作
    pub max_concurrent_admissions: usize,
    // Maximum inbound or outbound payload bytes 单条入站或出站负载的最大字节数
    pub max_message_bytes: usize,
    // Reserve max_message_bytes for every outbound queue slot 为每个出站队列槽位预留 max_message_bytes
    pub max_queue_bytes: usize,
    // Per-session message token capacity and refill per second 每会话消息令牌容量及每秒补充量
    pub inbound_messages_per_second: usize,
    // Per-session byte token capacity and refill per second 每会话字节令牌容量及每秒补充量
    pub inbound_bytes_per_second: usize,
}

impl Default for ResourceLimits {
    fn default() -> Self {
        Self {
            max_connections: 10_000,
            max_concurrent_admissions: 128,
            max_message_bytes: 64 * 1024,
            max_queue_bytes: 4 * 1024 * 1024,
            inbound_messages_per_second: 120,
            inbound_bytes_per_second: 1024 * 1024,
        }
    }
}

impl ResourceLimits {
    // Reject unusable budgets before acquiring runtime resources 获取运行时资源前拒绝不可用预算
    pub fn validate(&self) -> Result<()> {
        for (name, value) in [
            ("max_connections", self.max_connections),
            ("max_concurrent_admissions", self.max_concurrent_admissions),
            ("max_message_bytes", self.max_message_bytes),
            ("max_queue_bytes", self.max_queue_bytes),
            (
                "inbound_messages_per_second",
                self.inbound_messages_per_second,
            ),
            ("inbound_bytes_per_second", self.inbound_bytes_per_second),
        ] {
            if value == 0 || value > tokio::sync::Semaphore::MAX_PERMITS {
                return Err(RustWingError::InvalidConfig(format!(
                    "{name} must be between 1 and Semaphore::MAX_PERMITS"
                )));
            }
        }
        if self.max_queue_bytes < self.max_message_bytes
            || self.inbound_bytes_per_second < self.max_message_bytes
        {
            return Err(RustWingError::InvalidConfig(
                "queue and inbound byte budgets must fit max_message_bytes".into(),
            ));
        }
        Ok(())
    }

    // Bound unchecked constructors too; checked constructors still reject invalid budgets 非校验构造器也保持有界，校验构造器仍拒绝无效预算
    pub(crate) fn effective_message_bytes(&self) -> usize {
        self.max_message_bytes.min(self.max_queue_bytes).max(1)
    }

    pub(crate) fn queue_capacity(&self, requested: usize) -> usize {
        requested
            .min(self.max_queue_bytes / self.effective_message_bytes())
            .max(1)
    }
}
