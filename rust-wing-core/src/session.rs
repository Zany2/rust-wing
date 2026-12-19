use std::sync::atomic::{AtomicI64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant, SystemTime};

use serde::Serialize;
use tokio::sync::{OwnedSemaphorePermit, mpsc, watch};

use crate::config::ResourceLimits;
use crate::error::{Result, RustWingError};
use crate::identity::{ClientId, ConnectionType, Identity, NodeId, SessionId, UserId};
use crate::manager::RoomIndex;
use crate::protocol::{OutboundFrame, now_millis};

pub(crate) mod traffic;
use traffic::TrafficStats;

// Closing preserves whether admission ever succeeded 关闭时保留曾经接入成功的标记
const ADMITTED: u8 = 1;
const CLOSED: u8 = 2;

// Shareable live session handle 可共享的活跃会话句柄
#[derive(Debug, Clone)]
pub struct Session {
    // Shared mutable session state 共享的可变会话状态
    inner: Arc<SessionInner>,
}

// Internal session state 内部会话状态
#[derive(Debug)]
struct SessionInner {
    traffic: Arc<TrafficStats>,
    // Direct close must also release memberships without retaining the manager 直接关闭也要释放成员关系，且不延长管理器生命周期
    rooms: Mutex<Weak<RoomIndex>>,
    // Session-owned limits and capacity reservation 会话持有的限制与容量预留
    limits: ResourceLimits,
    connection_slot: Mutex<Option<OwnedSemaphorePermit>>,
    // Serialize dual token accounting using a monotonic clock 使用单调时钟串行计量两种令牌
    inbound_budget: Mutex<InboundBudget>,
    // Elapsed-time state is independent from serializable wall-clock timestamps 经过时长状态独立于可序列化的系统时间戳
    liveness: Mutex<Liveness>,
    // Stable session identifier 稳定会话标识
    id: SessionId,
    // Owning node identifier 所属节点标识
    node_id: NodeId,
    // Logical client identity 逻辑客户端身份
    identity: Identity,
    // Initial connection time 初始连接时间
    connected_at: SystemTime,
    // Non-blocking outbound sender 非阻塞出站发送端
    sender: mpsc::Sender<OutboundFrame>,
    // Latest activity time 最新活跃时间
    last_active_time: AtomicI64,
    // Latest accepted heartbeat time 最新已接收心跳时间
    last_heartbeat_time: AtomicI64,
    // Latest client-reported heartbeat time 最新客户端上报心跳时间
    client_heartbeat_time: AtomicI64,
    // Latest liveness probe send time 最新存活探测发送时间
    last_probe_time: AtomicI64,
    // Admission competes atomically with direct closure 接入确认与直接关闭原子互斥
    lifecycle: AtomicU8,
    // Close reason signal independent from the bounded frame queue 独立于有界帧队列的关闭原因信号
    close_signal: watch::Sender<Option<Vec<u8>>>,
}

#[derive(Debug)]
struct InboundBudget {
    updated_at: Instant,
    messages: f64,
    bytes: f64,
}

#[derive(Debug)]
struct Liveness {
    last_active: Instant,
    probe_sent: Option<Instant>,
}

// New session plus its outbound receiver 新会话及其出站接收端
#[derive(Debug)]
pub struct AcceptedSession {
    // Accepted session handle 已接收的会话句柄
    pub session: Session,
    // Frames waiting to be written 待写出的帧
    pub outbound: mpsc::Receiver<OutboundFrame>,
}

// Immutable session view 不可变会话视图
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SessionSnapshot {
    // Session identifier 会话标识
    pub id: SessionId,
    // Owning node identifier 所属节点标识
    pub node_id: NodeId,
    // Connection system identifier 连接体系标识
    pub connection_type: ConnectionType,
    // Owning user identifier 所属用户标识
    pub user_id: UserId,
    // Optional client identifier 可选客户端标识
    pub client_id: Option<ClientId>,
    // Connection establishment time 建立连接时间
    pub connected_at: SystemTime,
    // Latest activity time 最新活跃时间
    pub last_active_time: i64,
    // Latest accepted heartbeat time 最新已接收心跳时间
    pub last_heartbeat_time: i64,
    // Latest client heartbeat time 最新客户端心跳时间
    pub client_heartbeat_time: i64,
    // Latest liveness probe send time 最新存活探测发送时间
    pub last_probe_time: i64,
    // Whether a liveness probe is waiting for activity 是否存在等待活跃响应的存活探测
    pub probe_pending: bool,
    // Closed-state snapshot 关闭状态快照
    pub closed: bool,
}

impl AcceptedSession {
    // Create a session and its bounded outbound queue 创建会话及其有界出站队列
    #[cfg(test)]
    pub(crate) fn new(node_id: NodeId, identity: Identity, capacity: usize) -> Self {
        let accepted = Self::with_limits(
            node_id,
            identity,
            capacity,
            ResourceLimits::default(),
            None,
            Arc::default(),
        );
        assert!(accepted.session.try_admit());
        accepted
    }

    pub(crate) fn with_limits(
        node_id: NodeId,
        identity: Identity,
        capacity: usize,
        limits: ResourceLimits,
        connection_slot: Option<OwnedSemaphorePermit>,
        traffic: Arc<TrafficStats>,
    ) -> Self {
        // Allocate the bounded channel used by writers 分配写端使用的有界通道
        let (sender, outbound) = mpsc::channel(limits.queue_capacity(capacity));
        // Keep close notifications deliverable even when the frame queue is full 即使帧队列已满也保持关闭通知可投递
        let (close_signal, _) = watch::channel(None);
        // Capture the initial activity timestamp 记录初始活跃时间戳
        let now = now_millis();
        // Assemble the shared session state 组装共享会话状态
        let session = Session {
            inner: Arc::new(SessionInner {
                traffic,
                rooms: Mutex::new(Weak::new()),
                inbound_budget: Mutex::new(InboundBudget {
                    updated_at: Instant::now(),
                    messages: limits.inbound_messages_per_second as f64,
                    bytes: limits.inbound_bytes_per_second as f64,
                }),
                liveness: Mutex::new(Liveness {
                    last_active: Instant::now(),
                    probe_sent: None,
                }),
                limits,
                connection_slot: Mutex::new(connection_slot),
                id: SessionId::generate(&node_id),
                node_id,
                identity,
                connected_at: SystemTime::now(),
                sender,
                last_active_time: AtomicI64::new(now),
                last_heartbeat_time: AtomicI64::new(0),
                client_heartbeat_time: AtomicI64::new(0),
                last_probe_time: AtomicI64::new(0),
                lifecycle: AtomicU8::new(0),
                close_signal,
            }),
        };

        // Return both the handle and receive side 同时返回句柄和接收端
        Self { session, outbound }
    }
}

impl Session {
    // Borrow the session identifier 借用会话标识
    pub fn id(&self) -> &SessionId {
        &self.inner.id
    }

    // Borrow the owning node identifier 借用所属节点标识
    pub fn node_id(&self) -> &NodeId {
        &self.inner.node_id
    }

    // Borrow the logical identity 借用逻辑身份
    pub fn identity(&self) -> &Identity {
        &self.inner.identity
    }

    // Borrow the connection system identifier 借用连接体系标识
    pub fn connection_type(&self) -> &ConnectionType {
        &self.inner.identity.connection_type
    }

    // Borrow the owning user identifier 借用所属用户标识
    pub fn user_id(&self) -> &UserId {
        &self.inner.identity.user_id
    }

    // Borrow the optional client identifier 借用可选客户端标识
    pub fn client_id(&self) -> Option<&ClientId> {
        self.inner.identity.client_id.as_ref()
    }

    // Record generic activity 记录通用活跃状态
    pub fn mark_active(&self) {
        self.record_activity(now_millis());
    }

    fn record_activity(&self, timestamp: i64) {
        let mut liveness = self
            .inner
            .liveness
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        liveness.last_active = Instant::now();
        liveness.probe_sent = None;
        self.inner
            .last_active_time
            .store(timestamp, Ordering::Relaxed);
        self.inner.last_probe_time.store(0, Ordering::Relaxed);
    }

    // Record a heartbeat and optional client timestamp 记录心跳及可选客户端时间戳
    pub fn mark_heartbeat(&self, client_heartbeat_time: Option<i64>) {
        // Capture one consistent server timestamp 记录一个一致的服务端时间戳
        let now = now_millis();
        // Heartbeats also count as general activity 心跳同样代表一般活跃
        self.record_activity(now);
        // Persist the server-side heartbeat time 保存服务端心跳时间
        self.inner.last_heartbeat_time.store(now, Ordering::Relaxed);
        // Update the client-side heartbeat time when provided 若提供则更新客户端心跳时间
        if let Some(client_time) = client_heartbeat_time {
            self.inner
                .client_heartbeat_time
                .store(client_time, Ordering::Relaxed);
        }
    }

    // Queue a frame without blocking the caller 以非阻塞方式将帧放入队列
    pub fn enqueue(&self, frame: OutboundFrame) -> Result<()> {
        let bytes = frame.payload.len();
        let result = self.enqueue_inner(frame);
        self.inner.traffic.record_enqueue(bytes, result.is_ok());
        result
    }

    fn enqueue_inner(&self, frame: OutboundFrame) -> Result<()> {
        // Only confirmed, open sessions can receive frames 仅已确认接入且未关闭的会话可接收帧
        if self.inner.lifecycle.load(Ordering::Acquire) != ADMITTED {
            return Err(RustWingError::SessionClosed);
        }
        self.check_message_size(frame.payload.len())?;
        frame.validate()?;

        // Apply bounded backpressure through try_send 通过 try_send 施加有界背压
        match self.inner.sender.try_send(frame) {
            Ok(()) => Ok(()),
            Err(mpsc::error::TrySendError::Full(_)) => {
                // Let the owning manager decide how to terminate the session 由所属管理器决定如何终止会话
                Err(RustWingError::QueueFull)
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                // Report receiver loss without mutating lifecycle ownership 报告接收端丢失且不越权修改生命周期
                Err(RustWingError::SessionClosed)
            }
        }
    }

    // Called with the membership write lock held so a concurrent close cannot miss a join 在成员写锁内登记，防止并发关闭遗漏新成员
    pub(crate) fn track_rooms(&self, index: &Arc<RoomIndex>) -> Result<()> {
        let mut rooms = self
            .inner
            .rooms
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if !self.was_admitted() || self.is_closed() {
            return Err(RustWingError::SessionClosed);
        }
        *rooms = Arc::downgrade(index);
        Ok(())
    }

    // Release the per-session lock before taking the shared index lock 先释放会话锁再获取共享索引锁
    pub(crate) fn clear_rooms(&self) {
        let rooms = std::mem::take(
            &mut *self
                .inner
                .rooms
                .lock()
                .unwrap_or_else(|error| error.into_inner()),
        );
        if let Some(index) = rooms.upgrade() {
            index.remove_session(self);
        }
    }

    // Mark the session closed and notify the writer 标记会话关闭并通知写端
    pub fn close(&self, reason: impl Into<Vec<u8>>) {
        // Only the first closer emits a close frame 仅首次关闭者发送关闭帧
        if self.inner.lifecycle.fetch_or(CLOSED, Ordering::AcqRel) & CLOSED == 0 {
            self.clear_rooms();
            self.inner
                .connection_slot
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .take();
            // Close control payloads have a 123-byte UTF-8 reason budget 关闭控制帧的 UTF-8 原因预算为 123 字节
            let raw = reason.into();
            let reason = String::from_utf8_lossy(&raw);
            let mut end = reason
                .len()
                .min(123)
                .min(self.inner.limits.effective_message_bytes());
            while !reason.is_char_boundary(end) {
                end -= 1;
            }
            let reason = reason.as_bytes()[..end].to_vec();
            let _ = self
                .inner
                .sender
                .try_send(OutboundFrame::close(reason.clone()));
            self.inner.close_signal.send_replace(Some(reason));
        }
    }

    // Subscribe to a close reason that cannot be blocked by frame backpressure 订阅不会被帧背压阻塞的关闭原因
    pub fn subscribe_close(&self) -> watch::Receiver<Option<Vec<u8>>> {
        self.inner.close_signal.subscribe()
    }

    pub(crate) fn try_admit(&self) -> bool {
        self.inner
            .lifecycle
            .compare_exchange(0, ADMITTED, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    pub(crate) fn was_admitted(&self) -> bool {
        self.inner.lifecycle.load(Ordering::Acquire) & ADMITTED != 0
    }

    // Read the current closed state 读取当前关闭状态
    pub fn is_closed(&self) -> bool {
        self.inner.lifecycle.load(Ordering::Acquire) & CLOSED != 0
    }

    fn check_message_size(&self, bytes: usize) -> Result<()> {
        let limit = self.inner.limits.effective_message_bytes();
        if bytes > limit {
            return Err(RustWingError::MessageTooLarge { limit });
        }
        Ok(())
    }

    // Charge inbound traffic before parsing or external work; excess traffic is rejected 在解析或外部工作前计量入站流量，拒绝超量流量
    pub fn check_inbound(&self, bytes: usize) -> Result<()> {
        let result = self.check_inbound_inner(bytes);
        self.inner.traffic.record_inbound(
            bytes,
            result.is_ok(),
            matches!(result, Err(RustWingError::RateLimited)),
        );
        result
    }

    fn check_inbound_inner(&self, bytes: usize) -> Result<()> {
        if self.is_closed() {
            return Err(RustWingError::SessionClosed);
        }
        self.check_message_size(bytes)?;
        let mut budget = self
            .inner
            .inbound_budget
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let now = Instant::now();
        let elapsed = now.duration_since(budget.updated_at).as_secs_f64();
        let messages = self.inner.limits.inbound_messages_per_second as f64;
        let byte_limit = self.inner.limits.inbound_bytes_per_second as f64;
        budget.messages = (budget.messages + elapsed * messages).min(messages);
        budget.bytes = (budget.bytes + elapsed * byte_limit).min(byte_limit);
        budget.updated_at = now;
        if budget.messages < 1.0 || budget.bytes < bytes as f64 {
            return Err(RustWingError::RateLimited);
        }
        budget.messages -= 1.0;
        budget.bytes -= bytes as f64;
        Ok(())
    }

    // Transport adapters report each explicit write once; success means sink completion, not peer ACK 传输适配器每次显式写入报告一次；成功表示写端完成而非对端确认
    pub fn record_transport_write(&self, payload_bytes: usize, success: bool) {
        if success {
            self.inner.traffic.written.fetch_add(1, Ordering::Relaxed);
            self.inner
                .traffic
                .written_bytes
                .fetch_add(payload_bytes as u64, Ordering::Relaxed);
        } else {
            self.inner
                .traffic
                .write_failed
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    // Check whether the session exceeded the inactivity timeout 检查会话是否超过不活跃超时
    pub fn is_inactive(&self, timeout: Duration) -> bool {
        self.inner
            .liveness
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .last_active
            .elapsed()
            >= timeout
    }

    // Mark that a liveness probe was sent 标记已经发送存活探测
    pub(crate) fn mark_probe_sent(&self) -> i64 {
        let mut liveness = self
            .inner
            .liveness
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let now = now_millis();
        liveness.probe_sent = Some(Instant::now());
        self.inner.last_probe_time.store(now, Ordering::Relaxed);
        now
    }

    // Clear any pending liveness probe 清除待确认的存活探测
    pub(crate) fn clear_probe(&self) {
        let mut liveness = self
            .inner
            .liveness
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        liveness.probe_sent = None;
        self.inner.last_probe_time.store(0, Ordering::Relaxed);
    }

    // Read whether a liveness probe is pending 读取是否存在待确认存活探测
    pub(crate) fn probe_pending(&self) -> bool {
        self.inner
            .liveness
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .probe_sent
            .is_some()
    }

    // Check whether the pending liveness probe has expired 检查待确认存活探测是否已超时
    pub(crate) fn probe_expired(&self, timeout: Duration) -> bool {
        self.inner
            .liveness
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .probe_sent
            .is_some_and(|sent| sent.elapsed() >= timeout)
    }

    // Capture an immutable snapshot of live state 捕获活跃状态的不可变快照
    pub fn snapshot(&self) -> SessionSnapshot {
        SessionSnapshot {
            id: self.inner.id.clone(),
            node_id: self.inner.node_id.clone(),
            connection_type: self.inner.identity.connection_type.clone(),
            user_id: self.inner.identity.user_id.clone(),
            client_id: self.inner.identity.client_id.clone(),
            connected_at: self.inner.connected_at,
            last_active_time: self.inner.last_active_time.load(Ordering::Relaxed),
            last_heartbeat_time: self.inner.last_heartbeat_time.load(Ordering::Relaxed),
            client_heartbeat_time: self.inner.client_heartbeat_time.load(Ordering::Relaxed),
            last_probe_time: self.inner.last_probe_time.load(Ordering::Relaxed),
            probe_pending: self.probe_pending(),
            closed: self.is_closed(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn accepted() -> AcceptedSession {
        AcceptedSession::new(
            NodeId::from("test"),
            Identity::default_connection("alice"),
            8,
        )
    }

    // Display timestamps must not drive elapsed-time decisions 展示时间戳不得驱动经过时长判断
    #[test]
    fn wall_clock_activity_changes_do_not_expire_recent_sessions() {
        let accepted = accepted();
        for timestamp in [i64::MIN, i64::MAX] {
            accepted
                .session
                .inner
                .last_active_time
                .store(timestamp, Ordering::Relaxed);
            assert!(!accepted.session.is_inactive(Duration::from_secs(60)));
        }
    }

    #[test]
    fn wall_clock_probe_changes_do_not_expire_recent_probes() {
        let accepted = accepted();
        accepted.session.mark_probe_sent();
        for timestamp in [i64::MIN, i64::MAX] {
            accepted
                .session
                .inner
                .last_probe_time
                .store(timestamp, Ordering::Relaxed);
            assert!(!accepted.session.probe_expired(Duration::from_secs(60)));
        }
    }

    // Future display timestamps cannot hide elapsed inactivity or an expired probe 未来展示时间戳不能掩盖已流逝的失活或探测超时
    #[test]
    fn elapsed_liveness_expires_independently_of_display_timestamps() {
        let accepted = accepted();
        let session = &accepted.session;
        session.mark_probe_sent();
        {
            let mut liveness = session.inner.liveness.lock().unwrap();
            liveness.last_active = Instant::now() - Duration::from_secs(120);
            liveness.probe_sent = Some(Instant::now() - Duration::from_secs(120));
        }
        session
            .inner
            .last_active_time
            .store(i64::MAX, Ordering::Relaxed);
        session
            .inner
            .last_probe_time
            .store(i64::MAX, Ordering::Relaxed);
        assert!(session.is_inactive(Duration::from_secs(60)));
        assert!(session.probe_expired(Duration::from_secs(60)));
        session.mark_heartbeat(Some(42));
        assert!(!session.is_inactive(Duration::from_secs(60)));
        assert!(!session.probe_pending());
        assert!(!session.probe_expired(Duration::ZERO));
        let snapshot = session.snapshot();
        assert_eq!(snapshot.client_heartbeat_time, 42);
        assert_eq!(snapshot.last_probe_time, 0);
        assert!(snapshot.last_heartbeat_time > 0);
        session.mark_probe_sent();
        session.mark_active();
        assert!(!session.probe_pending());
    }
}
