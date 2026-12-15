use std::fmt::Write;

use rust_wing_core::{RuntimeHealth, RuntimeStatus, StatsSnapshot};

// Export only local measurements; cluster estimates and free-form text are omitted 仅导出本地测量，省略集群估计值与自由文本
pub(super) fn render(stats: &StatsSnapshot, health: &RuntimeHealth) -> String {
    let mut output = String::with_capacity(8192);
    for (name, help, value) in [
        (
            "local_connections",
            "Active local sessions.",
            stats.local_connections as u64,
        ),
        (
            "local_users",
            "Distinct local users across connection systems.",
            stats.local_users as u64,
        ),
        (
            "active_transports",
            "Managed transports not fully released, including closing tasks.",
            stats.active_transports as u64,
        ),
        (
            "pending_presence_cleanup",
            "Exact routes waiting for confirmed deletion.",
            stats.pending_presence_cleanup as u64,
        ),
        (
            "cluster_enabled",
            "Whether cluster routing is configured.",
            health.cluster_enabled as u64,
        ),
        (
            "node_lease_healthy",
            "Cached node lease health; one for standalone runtimes.",
            health.node_lease_healthy as u64,
        ),
        (
            "node_subscriber_ready",
            "Reported node subscriber readiness; one without a managed subscriber.",
            health.node_subscriber_ready as u64,
        ),
        (
            "maintenance_enabled",
            "Whether managed maintenance is configured.",
            health.maintenance_enabled as u64,
        ),
        (
            "maintenance_running",
            "Whether the maintenance task is running.",
            health.maintenance_running as u64,
        ),
        (
            "runtime_ready",
            "Whether the runtime currently accepts new sessions.",
            (health.status == RuntimeStatus::Running) as u64,
        ),
    ] {
        metric(&mut output, name, "gauge", help, value);
    }
    for (name, help, value) in [
        (
            "outbound_bytes_enqueued_total",
            "Payload bytes accepted by local queues, excluding protocol overhead.",
            stats.outbound_bytes_enqueued_total,
        ),
        (
            "inbound_frames_accepted_total",
            "Inbound messages accepted by session budgets.",
            stats.inbound_frames_accepted_total,
        ),
        (
            "inbound_bytes_accepted_total",
            "Accepted inbound payload bytes.",
            stats.inbound_bytes_accepted_total,
        ),
        (
            "inbound_frames_rejected_total",
            "Failed inbound budget checks.",
            stats.inbound_frames_rejected_total,
        ),
        (
            "inbound_rate_limited_total",
            "Rate-limited inbound checks, a subset of rejected checks.",
            stats.inbound_rate_limited_total,
        ),
        (
            "outbound_frames_written_total",
            "Explicit transport writes completed by the sink, not client acknowledgements.",
            stats.outbound_frames_written_total,
        ),
        (
            "outbound_bytes_written_total",
            "Successful explicit transport write payload bytes.",
            stats.outbound_bytes_written_total,
        ),
        (
            "outbound_write_failures_total",
            "Failed or cancelled explicit transport writes.",
            stats.outbound_write_failures_total,
        ),
        (
            "presence_cleanup_retries_total",
            "Automatic retries started within cleanup calls, excluding initial attempts.",
            stats.presence_cleanup_retries_total,
        ),
        (
            "presence_cleanup_failures_total",
            "Cleanup calls that exhausted all attempts, not distinct sessions.",
            stats.presence_cleanup_failures_total,
        ),
        (
            "outbound_queue_full_disconnects_total",
            "Distinct sessions disconnected because their outbound queue was full.",
            stats.outbound_queue_full_disconnects_total,
        ),
        (
            "outbound_frames_enqueued_total",
            "Frames accepted by local outbound queues.",
            stats.outbound_frames_enqueued_total,
        ),
        (
            "outbound_frames_failed_total",
            "Frames rejected by local outbound queues.",
            stats.outbound_frames_failed_total,
        ),
        (
            "cluster_publishes_success_total",
            "Successful node publishes, not recipient or client acknowledgements.",
            stats.cluster_publishes_success_total,
        ),
        (
            "cluster_publishes_failed_total",
            "Failed node publishes; a timeout can have an uncertain remote outcome.",
            stats.cluster_publishes_failed_total,
        ),
        (
            "maintenance_probes_sent_total",
            "Liveness probes successfully queued by maintenance.",
            stats.maintenance_probes_sent_total,
        ),
        (
            "maintenance_sessions_reaped_total",
            "Sessions removed by managed maintenance.",
            stats.maintenance_sessions_reaped_total,
        ),
        (
            "maintenance_errors_total",
            "Failed per-session maintenance operations.",
            stats.maintenance_errors_total,
        ),
        (
            "disconnected_local_sessions_total",
            "Local sessions removed by explicit disconnect APIs.",
            stats.disconnected_local_sessions_total,
        ),
        (
            "disconnected_remote_nodes_total",
            "Remote nodes notified by explicit disconnect APIs.",
            stats.disconnected_remote_nodes_total,
        ),
    ] {
        metric(&mut output, name, "counter", help, value);
    }
    output.push_str("# HELP rust_wing_runtime_status Runtime lifecycle state; exactly one state is one.\n# TYPE rust_wing_runtime_status gauge\n");
    for (state, status) in [
        ("starting", RuntimeStatus::Starting),
        ("running", RuntimeStatus::Running),
        ("degraded", RuntimeStatus::Degraded),
        ("draining", RuntimeStatus::Draining),
        ("stopping", RuntimeStatus::Stopping),
        ("stopped", RuntimeStatus::Stopped),
    ] {
        let _ = writeln!(
            output,
            "rust_wing_runtime_status{{state=\"{state}\"}} {}",
            (health.status == status) as u8
        );
    }
    output
}

fn metric(output: &mut String, name: &str, kind: &str, help: &str, value: u64) {
    // Formatting into a String is infallible 写入 String 的格式化不会失败
    let _ = writeln!(
        output,
        "# HELP rust_wing_{name} {help}\n# TYPE rust_wing_{name} {kind}\nrust_wing_{name} {value}"
    );
}
