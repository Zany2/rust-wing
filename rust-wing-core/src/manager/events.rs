use tokio::sync::broadcast;

use crate::lifecycle::{DisconnectCause, SessionEvent};

use super::RustWing;

impl RustWing {
    // Subscribe to non-blocking session lifecycle notifications 订阅非阻塞会话生命周期通知
    pub fn subscribe_session_events(&self) -> broadcast::Receiver<SessionEvent> {
        self.inner.session_events.subscribe()
    }

    // Publish one lifecycle notification without blocking session management 发布一条生命周期通知且不阻塞会话管理
    pub(super) fn emit_session_event(&self, event: SessionEvent) {
        match &event {
            SessionEvent::Connected { session } => tracing::debug!(
                event = "session_connected", node_id = %self.config().node_id, session_id = %session.id,
                "session connected"
            ),
            SessionEvent::Disconnected { session, cause } => {
                // Log the category without client reasons or business error messages 仅记录类别，不记录客户端原因或业务错误文本
                let cause = match cause {
                    DisconnectCause::ClientClosed { .. } => "client_closed",
                    DisconnectCause::ServerRequested { .. } => "server_requested",
                    DisconnectCause::Replaced => "replaced",
                    DisconnectCause::HeartbeatTimeout => "heartbeat_timeout",
                    DisconnectCause::TransportError { .. } => "transport_error",
                    DisconnectCause::OutboundQueueFull => "outbound_queue_full",
                    DisconnectCause::OutboundReceiverClosed => "outbound_receiver_closed",
                    DisconnectCause::ApplicationError { .. } => "application_error",
                    DisconnectCause::RuntimeShutdown => "runtime_shutdown",
                    DisconnectCause::Unregistered => "unregistered",
                };
                tracing::debug!(event = "session_disconnected", node_id = %self.config().node_id,
                    session_id = %session.id, cause, "session disconnected");
            }
        }
        let _ = self.inner.session_events.send(event);
    }
}
