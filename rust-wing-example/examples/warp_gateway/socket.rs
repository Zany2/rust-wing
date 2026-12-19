use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use rust_wing_core::{
    AcceptedSession, DisconnectCause, FrameKind, Identity, OutboundFrame, Result, RustWing,
    RustWingError, Session,
};
use tokio::time::timeout;
use warp::ws::{Message, WebSocket};

const WRITE_TIMEOUT: Duration = Duration::from_secs(5);
const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

pub(super) async fn accept(mut socket: WebSocket, wing: RustWing, id: Identity) {
    let mut accepted = match wing.accept(id).await {
        Ok(accepted) => accepted,
        Err(error) => {
            // The HTTP upgrade is committed. Signal a transient admission failure over WS HTTP 已升级，接入失败通过 WS 通知
            let close = match error {
                RustWingError::CapacityExceeded(_) | RustWingError::RuntimeNotReady(_) => {
                    Message::close_with(1013u16, "service unavailable")
                }
                _ => Message::close_with(1011u16, "session admission failed"),
            };
            let _ = timeout(CLOSE_TIMEOUT, socket.send(close)).await;
            return;
        }
    };
    let registered = accepted.session.clone();
    let manager = wing.clone();
    let transport = async move {
        let cause = drive(&mut socket, &manager, &mut accepted).await;
        let _ = manager
            .unregister_with_cause(&accepted.session, cause)
            .await;
    };
    // The core tracks the entire socket task, including cancellation 核心托管整个连接任务并处理取消
    match wing.spawn_session_transport(&registered, transport) {
        Ok(task) => {
            if let Err(error) = task.await {
                eprintln!("Warp transport failed: {error}");
            }
        }
        Err(_) => {
            // Registration can race with draining 登记时可能已经开始摘流
            let _ = wing.unregister(&registered).await;
        }
    }
}

async fn drive(
    socket: &mut WebSocket,
    wing: &RustWing,
    accepted: &mut AcceptedSession,
) -> DisconnectCause {
    let session = &accepted.session;
    let outbound = &mut accepted.outbound;
    let mut close = session.subscribe_close();
    loop {
        // Check the current signal before waiting, even if the queue is full 队列已满或订阅前已关闭时也能读到关闭原因
        let reason = close.borrow_and_update().clone();
        if let Some(reason) = reason {
            let reason = String::from_utf8_lossy(&reason).into_owned();
            finish(socket, session, 1000, reason.clone()).await;
            return DisconnectCause::ServerRequested { reason };
        }
        tokio::select! {
            _ = close.changed() => continue,
            frame = outbound.recv() => {
                let Some(frame) = frame else { return DisconnectCause::OutboundReceiverClosed };
                if session.is_closed() { continue; }
                let bytes = frame.payload.len();
                let message = match frame.kind {
                    FrameKind::Text => match String::from_utf8(frame.payload) {
                        Ok(text) => Message::text(text),
                        Err(_) => return application_error(&RustWingError::InvalidFrame("invalid UTF-8")),
                    },
                    FrameKind::Binary => Message::binary(frame.payload),
                    FrameKind::Ping => Message::ping(frame.payload),
                    FrameKind::Pong => Message::pong(frame.payload),
                    FrameKind::Close => {
                        session.close(frame.payload);
                        continue;
                    }
                };
                if !write(socket, session, message, bytes).await {
                    return DisconnectCause::TransportError { message: "websocket write failed".into() };
                }
            }
            incoming = socket.next() => {
                let Some(Ok(message)) = incoming else {
                    return DisconnectCause::TransportError { message: "websocket read failed".into() };
                };
                if message.is_close() {
                    // Tungstenite has already queued the close response 底层已排入关闭响应
                    let _ = timeout(CLOSE_TIMEOUT, socket.flush()).await;
                    let (code, reason) = message.close_frame().unzip();
                    return DisconnectCause::ClientClosed { code, reason: reason.map(str::to_owned) };
                }
                if session.is_closed() { continue; }
                if let Err(error) = inbound(wing, session, message).await {
                    let (code, reason, cause) = match error {
                        RustWingError::QueueFull => (1013, "write queue full", DisconnectCause::OutboundQueueFull),
                        RustWingError::MessageTooLarge { .. } => (1009, "message too large", application_error(&error)),
                        RustWingError::RateLimited | RustWingError::UnsupportedProtocolVersion(_) =>
                            (1008, "message policy violation", application_error(&error)),
                        RustWingError::SessionClosed => continue,
                        _ => (1011, "message handling failed", application_error(&error)),
                    };
                    // Reject new enqueues during the closing handshake 关闭握手期间不再接受新入队
                    session.close(reason);
                    finish(socket, session, code, reason.into()).await;
                    return cause;
                }
            }
        }
    }
}

fn application_error(error: &RustWingError) -> DisconnectCause {
    DisconnectCause::ApplicationError {
        message: error.to_string(),
    }
}

// Built-in heartbeats and application echoes share the bounded queue 内置心跳和业务回显共用有界队列
async fn inbound(wing: &RustWing, session: &Session, message: Message) -> Result<()> {
    session.check_inbound(message.as_bytes().len())?;
    if let Ok(text) = message.to_str()
        && wing.try_handle_heartbeat_text(session, text).await?
    {
        return Ok(());
    }
    wing.touch(session).await?;
    if session.is_closed() {
        return Ok(());
    }
    if message.is_text() {
        session.enqueue(OutboundFrame::text(message.into_bytes().to_vec()))?;
    } else if message.is_binary() {
        session.enqueue(OutboundFrame::binary(message.into_bytes().to_vec()))?;
    }
    // Tungstenite replies to Ping automatically Ping 由底层自动回复
    Ok(())
}

async fn write(socket: &mut WebSocket, session: &Session, message: Message, bytes: usize) -> bool {
    let success = matches!(
        timeout(WRITE_TIMEOUT, socket.send(message)).await,
        Ok(Ok(()))
    );
    session.record_transport_write(bytes, success);
    success
}

async fn finish(socket: &mut WebSocket, session: &Session, code: u16, reason: String) {
    let bytes = reason.len();
    if write(socket, session, Message::close_with(code, reason), bytes).await {
        // Stop dispatching application data during the close handshake 关闭握手期间不再派发业务消息
        let _ = timeout(CLOSE_TIMEOUT, async {
            while let Some(Ok(message)) = socket.next().await {
                if message.is_close() {
                    break;
                }
            }
        })
        .await;
    }
}
