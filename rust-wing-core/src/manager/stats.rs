use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use crate::error::{Result, RustWingError};
use crate::identity::{NodeId, SessionId};

use super::RustWing;

// Runtime counters shared by manager internals 管理器内部共享的运行计数器
#[derive(Default)]
pub(super) struct RuntimeStats {
    pub(super) traffic: Arc<crate::session::traffic::TrafficStats>,
    // Automatic retries started within each cleanup call 每次清理调用内实际开始的自动重试次数
    presence_cleanup_retries_total: AtomicU64,
    // Cleanup calls that exhausted their attempts 用尽尝试次数的清理调用数
    presence_cleanup_failures_total: AtomicU64,
    // Historical context of the latest exhausted cleanup 最近一次最终清理失败的历史上下文
    presence_cleanup_last_error: RwLock<Option<String>>,
    // Sessions removed because their bounded queue was full 因有界队列已满而移除的会话数
    outbound_queue_full_disconnects_total: AtomicU64,
    // Cluster publishes that completed successfully 集群发布成功完成的数量
    cluster_publishes_success_total: AtomicU64,
    // Cluster publishes that failed 集群发布失败的数量
    cluster_publishes_failed_total: AtomicU64,
    // Liveness probes successfully queued by maintenance 维护任务成功入队的存活探测数量
    maintenance_probes_sent_total: AtomicU64,
    // Sessions removed by managed maintenance 托管维护任务移除的会话数量
    maintenance_sessions_reaped_total: AtomicU64,
    // Failed per-session managed maintenance operations 托管维护中失败的单会话操作数
    maintenance_errors_total: AtomicU64,
    // Historical maintenance failure context 维护失败的历史上下文
    maintenance_last_error: RwLock<Option<String>>,
    // Local sessions disconnected by explicit APIs 显式断开接口移除的本地会话数量
    disconnected_local_sessions_total: AtomicU64,
    // Remote nodes notified by explicit disconnect APIs 显式断开接口通知的远端节点数量
    disconnected_remote_nodes_total: AtomicU64,
}

// Runtime statistics snapshot 运行统计快照
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct StatsSnapshot {
    // Payload bytes accepted by queues, excluding protocol overhead 队列接受的负载字节，不含协议开销
    pub outbound_bytes_enqueued_total: u64,
    // Inbound messages accepted by the session budget 会话预算接受的入站消息数
    pub inbound_frames_accepted_total: u64,
    // Accepted inbound payload bytes 接受的入站负载字节
    pub inbound_bytes_accepted_total: u64,
    // All failed inbound budget checks 入站预算检查失败总数
    pub inbound_frames_rejected_total: u64,
    // Rate-limited subset of rejected checks 拒绝检查中的速率超限数
    pub inbound_rate_limited_total: u64,
    // Explicit transport writes completed by the sink, not client acknowledgements 写端完成的显式传输写入，不代表客户端确认
    pub outbound_frames_written_total: u64,
    // Successful explicit write payload bytes 成功显式写入的负载字节
    pub outbound_bytes_written_total: u64,
    // Failed or cancelled explicit transport writes 失败或取消的显式传输写入
    pub outbound_write_failures_total: u64,
    // Current node identifier 当前节点标识
    pub node_id: NodeId,
    // Active local session count 当前本地活跃会话数
    pub local_connections: usize,
    // Managed transport tasks not yet fully released 尚未完全释放的托管传输任务数
    pub active_transports: usize,
    // Exact routes waiting for confirmed deletion 等待确认删除的精确路由数
    pub pending_presence_cleanup: usize,
    // Started automatic retries per cleanup call, excluding its initial attempt 各次清理调用内实际开始的自动重试总数，不含该次首次尝试
    pub presence_cleanup_retries_total: u64,
    // Cleanup calls that exhausted every attempt 用尽全部尝试次数的清理调用总数
    pub presence_cleanup_failures_total: u64,
    // Latest final cleanup failure; retained after recovery 最近一次最终清理失败，恢复后保留以供诊断
    pub presence_cleanup_last_error: Option<String>,
    // Sessions disconnected once because of queue saturation 因队列饱和而断开的去重会话总数
    pub outbound_queue_full_disconnects_total: u64,
    // Unique local user count 当前本地去重用户数
    pub local_users: usize,
    // Live nodes in detailed snapshots; local snapshots estimate only this node 详细快照为实时节点数，本地快照仅估计当前节点
    pub cluster_nodes: usize,
    // Live routes in detailed snapshots; local snapshots estimate from local connections 详细快照为实时路由数，本地快照按本地连接估计
    pub cluster_routes: usize,
    // Local outbound frames accepted by session queues 本地会话队列接受的出站帧总数
    pub outbound_frames_enqueued_total: u64,
    // Local outbound frames rejected by session queues 本地会话队列拒绝的出站帧总数
    pub outbound_frames_failed_total: u64,
    // Cluster publishes that completed successfully 集群发布成功总数
    pub cluster_publishes_success_total: u64,
    // Cluster publishes that failed 集群发布失败总数
    pub cluster_publishes_failed_total: u64,
    // Liveness probes successfully queued by maintenance 维护任务成功入队的存活探测总数
    pub maintenance_probes_sent_total: u64,
    // Sessions removed by managed maintenance 托管维护任务移除的会话总数
    pub maintenance_sessions_reaped_total: u64,
    // Failed per-session maintenance operations 单会话维护操作失败总数
    pub maintenance_errors_total: u64,
    // Latest maintenance error; retained after recovery 最近一次维护错误，恢复后保留
    pub maintenance_last_error: Option<String>,
    // Local sessions disconnected by explicit APIs 显式断开接口移除的本地会话总数
    pub disconnected_local_sessions_total: u64,
    // Remote nodes notified by explicit disconnect APIs 显式断开接口通知的远端节点总数
    pub disconnected_remote_nodes_total: u64,
}

impl RustWing {
    // Capture a lightweight runtime statistics snapshot 捕获轻量运行统计快照
    pub fn stats_snapshot(&self) -> Result<StatsSnapshot> {
        let cluster_enabled = self.inner.cluster.is_some() && self.inner.config.cluster.enabled;
        let local_connections = self.connection_count()?;
        Ok(self.inner.stats.snapshot(
            self,
            local_connections,
            usize::from(cluster_enabled),
            if cluster_enabled {
                local_connections
            } else {
                0
            },
        ))
    }

    // Capture a detailed runtime statistics snapshot with live cluster visibility 捕获包含实时集群可见性的详细运行统计快照
    pub async fn detailed_stats_snapshot(&self) -> Result<StatsSnapshot> {
        let cluster_enabled = self.inner.cluster.is_some() && self.inner.config.cluster.enabled;
        let local_connections = self.connection_count()?;
        let cluster_nodes = if cluster_enabled {
            self.list_cluster_nodes().await?.len()
        } else {
            0
        };
        let cluster_routes = if cluster_enabled {
            self.list_all_cluster_routes().await?.len()
        } else {
            0
        };
        Ok(self
            .inner
            .stats
            .snapshot(self, local_connections, cluster_nodes, cluster_routes))
    }
}

impl RuntimeStats {
    // Count retries when they start, rather than when a delay is scheduled 在重试开始而非安排退避时计数
    pub(super) fn record_presence_cleanup_retry(&self) {
        self.presence_cleanup_retries_total
            .fetch_add(1, Ordering::Relaxed);
    }

    // Retain the final backend error independently from current readiness 将最终后端错误独立于当前就绪状态保留
    pub(super) fn record_presence_cleanup_failure(
        &self,
        session_id: &SessionId,
        error: &RustWingError,
    ) {
        tracing::warn!(event = "presence_cleanup_exhausted", session_id = %session_id, error_kind = error.kind(),
            "presence cleanup exhausted retries");
        *self
            .presence_cleanup_last_error
            .write()
            .unwrap_or_else(|error| error.into_inner()) =
            Some(format!("session {session_id}: {error}"));
        self.presence_cleanup_failures_total
            .fetch_add(1, Ordering::Relaxed);
    }

    // Called only after the session has been removed exactly once 仅在会话被精确移除一次后调用
    pub(super) fn record_queue_full_disconnect(&self) {
        self.outbound_queue_full_disconnects_total
            .fetch_add(1, Ordering::Relaxed);
    }

    // Record one successful cluster publish 记录一次成功的集群发布
    pub(super) fn record_cluster_publish_success(&self) {
        self.cluster_publishes_success_total
            .fetch_add(1, Ordering::Relaxed);
    }

    // Record one failed cluster publish 记录一次失败的集群发布
    pub(super) fn record_cluster_publish_failed(&self) {
        self.cluster_publishes_failed_total
            .fetch_add(1, Ordering::Relaxed);
    }

    // Record one successfully queued liveness probe 记录一个成功入队的存活探测
    pub(super) fn record_maintenance_probe_sent(&self) {
        self.maintenance_probes_sent_total
            .fetch_add(1, Ordering::Relaxed);
    }

    // Record sessions reaped by managed maintenance 记录托管维护移除的会话数量
    pub(super) fn record_maintenance_sessions_reaped(&self, count: usize) {
        self.maintenance_sessions_reaped_total
            .fetch_add(count as u64, Ordering::Relaxed);
    }

    // Record one failed session operation while allowing the batch to continue 记录一次会话操作失败并允许批次继续
    pub(super) fn record_maintenance_error(&self, session_id: &SessionId, error: &RustWingError) {
        tracing::warn!(event = "maintenance_operation_failed", session_id = %session_id, error_kind = error.kind(),
            "session maintenance failed");
        *self
            .maintenance_last_error
            .write()
            .unwrap_or_else(|error| error.into_inner()) =
            Some(format!("session {session_id}: {error}"));
        self.maintenance_errors_total
            .fetch_add(1, Ordering::Relaxed);
    }

    // Record sessions and nodes disconnected by explicit APIs 记录显式断开接口移除的会话和通知的节点
    pub(super) fn record_disconnect(&self, local_sessions: usize, remote_nodes: usize) {
        self.disconnected_local_sessions_total
            .fetch_add(local_sessions as u64, Ordering::Relaxed);
        self.disconnected_remote_nodes_total
            .fetch_add(remote_nodes as u64, Ordering::Relaxed);
    }

    // Capture counter values for a public snapshot 捕获计数器值用于公开快照
    pub(super) fn snapshot(
        &self,
        wing: &RustWing,
        local_connections: usize,
        cluster_nodes: usize,
        cluster_routes: usize,
    ) -> StatsSnapshot {
        StatsSnapshot {
            outbound_bytes_enqueued_total: self.traffic.enqueued_bytes.load(Ordering::Relaxed),
            inbound_frames_accepted_total: self.traffic.inbound_accepted.load(Ordering::Relaxed),
            inbound_bytes_accepted_total: self.traffic.inbound_bytes.load(Ordering::Relaxed),
            inbound_frames_rejected_total: self.traffic.inbound_rejected.load(Ordering::Relaxed),
            inbound_rate_limited_total: self.traffic.rate_limited.load(Ordering::Relaxed),
            outbound_frames_written_total: self.traffic.written.load(Ordering::Relaxed),
            outbound_bytes_written_total: self.traffic.written_bytes.load(Ordering::Relaxed),
            outbound_write_failures_total: self.traffic.write_failed.load(Ordering::Relaxed),
            node_id: wing.config().node_id.clone(),
            local_connections,
            active_transports: wing.inner.transports.len(),
            pending_presence_cleanup: wing.pending_presence_cleanup_count(),
            presence_cleanup_retries_total: self
                .presence_cleanup_retries_total
                .load(Ordering::Relaxed),
            presence_cleanup_failures_total: self
                .presence_cleanup_failures_total
                .load(Ordering::Relaxed),
            presence_cleanup_last_error: self
                .presence_cleanup_last_error
                .read()
                .unwrap_or_else(|error| error.into_inner())
                .clone(),
            outbound_queue_full_disconnects_total: self
                .outbound_queue_full_disconnects_total
                .load(Ordering::Relaxed),
            local_users: wing.inner.registry.user_count(),
            cluster_nodes,
            cluster_routes,
            outbound_frames_enqueued_total: self.traffic.enqueued.load(Ordering::Relaxed),
            outbound_frames_failed_total: self.traffic.enqueue_failed.load(Ordering::Relaxed),
            cluster_publishes_success_total: self
                .cluster_publishes_success_total
                .load(Ordering::Relaxed),
            cluster_publishes_failed_total: self
                .cluster_publishes_failed_total
                .load(Ordering::Relaxed),
            maintenance_probes_sent_total: self
                .maintenance_probes_sent_total
                .load(Ordering::Relaxed),
            maintenance_sessions_reaped_total: self
                .maintenance_sessions_reaped_total
                .load(Ordering::Relaxed),
            maintenance_errors_total: self.maintenance_errors_total.load(Ordering::Relaxed),
            maintenance_last_error: self
                .maintenance_last_error
                .read()
                .unwrap_or_else(|error| error.into_inner())
                .clone(),
            disconnected_local_sessions_total: self
                .disconnected_local_sessions_total
                .load(Ordering::Relaxed),
            disconnected_remote_nodes_total: self
                .disconnected_remote_nodes_total
                .load(Ordering::Relaxed),
        }
    }
}
