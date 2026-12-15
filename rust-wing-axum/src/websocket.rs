use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade, close_code};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use futures_util::{Sink, SinkExt, StreamExt};
use rust_wing_core::{
    AcceptedSession, DisconnectCause, FrameKind, HEARTBEAT_EVENT, HeartbeatData, Identity,
    MessageType, OutboundFrame, Result, RuntimeStatus, RustWing, RustWingError, Session, WsMessage,
    now_millis,
};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

use crate::auth::{AxumAuthContext, AxumAuthPolicy, AxumAuthenticator};
use rust_wing_core::protocol::DEFAULT_PROTOCOL_VERSION;

// Slow peers cannot hold a socket writer indefinitely 慢客户端不能无限占用 socket 写任务
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
// Bound both the close response flush and the peer acknowledgement window 限制关闭响应刷出与对端确认的等待窗口
const CLOSE_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(1);

// Context passed to application message handlers 传递给应用消息处理器的上下文
#[derive(Clone)]
pub struct AxumMessageContext {
    // Shared RustWing manager 共享 RustWing 管理器
    pub wing: RustWing,
    // Current accepted session 当前已接收的会话
    pub session: Session,
}

// Application message callback contract 应用消息回调契约
#[async_trait]
pub trait AxumMessageHandler: Send + Sync + 'static {
    // Handle a non-heartbeat text message 处理非心跳文本消息
    async fn handle_text(&self, _context: AxumMessageContext, _text: String) -> Result<()> {
        Ok(())
    }

    // Handle a non-heartbeat binary message 处理非心跳二进制消息
    async fn handle_binary(&self, _context: AxumMessageContext, _bytes: Vec<u8>) -> Result<()> {
        Ok(())
    }
}

// Default message handler that ignores business payloads 默认忽略业务负载的消息处理器
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopAxumMessageHandler;

#[async_trait]
impl AxumMessageHandler for NoopAxumMessageHandler {}

// Upgrade an authenticated Axum WebSocket with the default handler 使用默认处理器升级已认证的 Axum WebSocket
pub fn upgrade(ws: WebSocketUpgrade, wing: RustWing, identity: Identity) -> Response {
    upgrade_with_handler(ws, wing, identity, NoopAxumMessageHandler)
}

// Upgrade an authenticated Axum WebSocket with an application handler 使用应用处理器升级已认证的 Axum WebSocket
pub fn upgrade_with_handler<H>(
    ws: WebSocketUpgrade,
    wing: RustWing,
    identity: Identity,
    handler: H,
) -> Response
where
    H: AxumMessageHandler,
{
    if !wing.is_ready() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "websocket runtime is not ready",
        )
            .into_response();
    }
    let handler = Arc::new(handler);
    // Apply the budget before WebSocket message assembly allocates a large payload 在 WebSocket 消息组装分配大负载前应用预算
    let max_message_bytes = wing
        .config()
        .limits
        .max_message_bytes
        .min(wing.config().limits.max_queue_bytes)
        .max(1);
    let ws = ws
        .max_message_size(max_message_bytes)
        .max_frame_size(max_message_bytes);
    ws.on_upgrade(move |socket| handle_socket(socket, wing, identity, handler))
        .into_response()
}

// Upgrade an authenticated Axum WebSocket after custom authentication using an application handler 先执行自定义认证再使用应用处理器升级已认证的 Axum WebSocket
pub async fn upgrade_with_auth<A, H>(
    ws: WebSocketUpgrade,
    wing: RustWing,
    context: AxumAuthContext,
    authenticator: A,
    handler: H,
) -> Response
where
    A: AxumAuthenticator,
    H: AxumMessageHandler,
{
    upgrade_with_auth_policy(
        ws,
        wing,
        context,
        authenticator,
        handler,
        AxumAuthPolicy::default(),
    )
    .await
}

// Apply origin policy and an authentication deadline before readiness and upgrade 就绪检查和升级之前应用 Origin 策略与认证期限
pub async fn upgrade_with_auth_policy<A, H>(
    ws: WebSocketUpgrade,
    wing: RustWing,
    context: AxumAuthContext,
    authenticator: A,
    handler: H,
    policy: AxumAuthPolicy,
) -> Response
where
    A: AxumAuthenticator,
    H: AxumMessageHandler,
{
    match policy.authenticate(&authenticator, context).await {
        Ok(identity) => upgrade_with_handler(ws, wing, identity, handler),
        Err(error) => error.into_response(),
    }
}

// Upgrade an authenticated Axum WebSocket after custom authentication using the default handler 先执行自定义认证再使用默认处理器升级已认证的 Axum WebSocket
pub async fn upgrade_with_auth_default_handler<A>(
    ws: WebSocketUpgrade,
    wing: RustWing,
    context: AxumAuthContext,
    authenticator: A,
) -> Response
where
    A: AxumAuthenticator,
{
    upgrade_with_auth(ws, wing, context, authenticator, NoopAxumMessageHandler).await
}

// Run one upgraded WebSocket until either side closes 运行一个已升级 WebSocket 直到任意一侧关闭
async fn handle_socket<H>(
    mut socket: WebSocket,
    wing: RustWing,
    identity: Identity,
    handler: Arc<H>,
) where
    H: AxumMessageHandler,
{
    // Register the authenticated connection before splitting the socket 拆分 socket 前先注册已认证连接
    let accepted = match wing.accept(identity).await {
        Ok(accepted) => accepted,
        Err(error) => {
            // HTTP 101 is already committed; finish with a WebSocket Close instead of a reset HTTP 101 已提交；使用 WebSocket Close 完成关闭而非直接重置
            let (code, reason) = if matches!(
                error,
                RustWingError::RuntimeNotReady(_) | RustWingError::CapacityExceeded(_)
            ) {
                (close_code::AGAIN, "service unavailable")
            } else {
                (close_code::ERROR, "session admission failed")
            };
            let close = Message::Close(Some(CloseFrame {
                code,
                reason: reason.into(),
            }));
            if matches!(
                tokio::time::timeout(WRITE_TIMEOUT, socket.send(close)).await,
                Ok(Ok(()))
            ) {
                let _ = tokio::time::timeout(CLOSE_HANDSHAKE_TIMEOUT, async {
                    while let Some(message) = socket.next().await {
                        if matches!(message, Ok(Message::Close(_)) | Err(_)) {
                            break;
                        }
                    }
                })
                .await;
            }
            return;
        }
    };

    let session = accepted.session.clone();
    let transport = run_socket(socket, wing.clone(), accepted, handler);
    let cause = match wing.spawn_session_transport(&session, transport) {
        Ok(task) => match task.await {
            Ok(()) => return,
            Err(error) => DisconnectCause::TransportError {
                message: format!("websocket transport task failed: {error}"),
            },
        },
        Err(error) => DisconnectCause::TransportError {
            message: error.to_string(),
        },
    };
    let _ = wing.unregister_with_cause(&session, cause).await;
}

async fn run_socket<H>(
    socket: WebSocket,
    wing: RustWing,
    accepted: AcceptedSession,
    handler: Arc<H>,
) where
    H: AxumMessageHandler,
{
    let session = accepted.session.clone();
    let mut outbound = accepted.outbound;
    let (sender, mut receiver) = socket.split();
    // The reader only borrows the sink to flush an automatic Close response 读端仅在刷出自动 Close 响应时借用写端
    let sender = Arc::new(Mutex::new(sender));
    let writer = sender.clone();

    // Forward RustWing outbound frames to the WebSocket writer 将 RustWing 出站帧转发到 WebSocket 写端
    let mut close_signal = session.subscribe_close();
    let writer_session = session.clone();
    let outbound_task = tokio::spawn(async move {
        loop {
            let pending_close = { close_signal.borrow_and_update().clone() };
            if let Some(reason) = pending_close {
                let reason = String::from_utf8_lossy(&reason).into_owned();
                let close = OutboundFrame::close(reason.clone());
                if let Err(cause) = write_session_frame(
                    &mut *writer.lock().await,
                    close,
                    WRITE_TIMEOUT,
                    &writer_session,
                )
                .await
                {
                    return cause;
                }
                return DisconnectCause::ServerRequested { reason };
            }
            tokio::select! {
                biased;
                changed = close_signal.changed() => {
                    if changed.is_err() {
                        return DisconnectCause::TransportError {
                            message: "session close signal closed".into(),
                        };
                    }
                }
                frame = outbound.recv() => {
                    let Some(frame) = frame else {
                        return DisconnectCause::TransportError {
                            message: "session outbound queue closed".into(),
                        };
                    };
                    let close_reason = (frame.kind == FrameKind::Close)
                        .then(|| String::from_utf8_lossy(&frame.payload).into_owned());
                    if let Some(reason) = &close_reason {
                        writer_session.close(reason.clone());
                    }
                    if let Err(cause) = write_session_frame(&mut *writer.lock().await, frame, WRITE_TIMEOUT, &writer_session).await {
                        return cause;
                    }
                    if let Some(reason) = close_reason {
                        return DisconnectCause::ServerRequested { reason };
                    }
                }
            }
        }
    });

    let inbound_wing = wing.clone();
    let inbound_session = session.clone();
    let inbound_handler = handler.clone();

    // Read inbound WebSocket messages and update RustWing state 读取入站 WebSocket 消息并更新 RustWing 状态
    let inbound_task = tokio::spawn(async move {
        let context = AxumMessageContext {
            wing: inbound_wing,
            session: inbound_session,
        };

        loop {
            let message = match receiver.next().await {
                Some(Ok(message)) => message,
                Some(Err(error)) => {
                    return DisconnectCause::TransportError {
                        message: error.to_string(),
                    };
                }
                None => {
                    return DisconnectCause::TransportError {
                        message: "websocket stream ended without a close frame".into(),
                    };
                }
            };
            if let Message::Close(frame) = message {
                // Axum queues the reply while reading; flush it before the writer is cancelled Axum 读取时已排入响应；取消写任务前先刷出
                if let Err(cause) = flush_close_reply(&sender, CLOSE_HANDSHAKE_TIMEOUT).await {
                    return cause;
                }
                return client_close_cause(frame);
            }
            match handle_inbound_message(context.clone(), inbound_handler.as_ref(), message).await {
                Ok(true) => {}
                Ok(false) => {
                    return DisconnectCause::ClientClosed {
                        code: None,
                        reason: None,
                    };
                }
                Err(error) => {
                    if matches!(
                        error,
                        RustWingError::RateLimited
                            | RustWingError::MessageTooLarge { .. }
                            | RustWingError::UnsupportedProtocolVersion(_)
                    ) {
                        let code = if matches!(
                            error,
                            RustWingError::RateLimited
                                | RustWingError::UnsupportedProtocolVersion(_)
                        ) {
                            close_code::POLICY
                        } else {
                            close_code::SIZE
                        };
                        let reason = error.to_string();
                        let bytes = reason.len();
                        let close = Message::Close(Some(CloseFrame {
                            code,
                            reason: reason.into(),
                        }));
                        let mut attempt = WriteAttempt {
                            session: &context.session,
                            reported: false,
                        };
                        let result = tokio::time::timeout(WRITE_TIMEOUT, async {
                            sender.lock().await.send(close).await
                        })
                        .await;
                        context
                            .session
                            .record_transport_write(bytes, matches!(result, Ok(Ok(()))));
                        attempt.reported = true;
                    }
                    return inbound_error_cause(error);
                }
            }
        }
    });

    // Stop when either task finishes so disconnect cleanup happens promptly 任意任务结束后立即做断开清理
    let cause = wait_for_socket_tasks(outbound_task, inbound_task, CLOSE_HANDSHAKE_TIMEOUT).await;
    let cause = if matches!(
        wing.runtime_status(),
        RuntimeStatus::Stopping | RuntimeStatus::Stopped
    ) {
        DisconnectCause::RuntimeShutdown
    } else {
        cause
    };
    let _ = wing.unregister_with_cause(&session, cause).await;
}

// Allow a bounded peer response after the writer exits, then cancel remaining work 写端退出后限时等待对端响应，再取消剩余工作
pub(crate) async fn wait_for_socket_tasks(
    mut outbound_task: JoinHandle<DisconnectCause>,
    mut inbound_task: JoinHandle<DisconnectCause>,
    close_timeout: Duration,
) -> DisconnectCause {
    let _cancellation =
        SocketTaskCancellation([outbound_task.abort_handle(), inbound_task.abort_handle()]);
    tokio::select! {
        result = &mut outbound_task => {
            let cause = socket_task_cause(result, "websocket writer task failed");
            match tokio::time::timeout(close_timeout, &mut inbound_task).await {
                Ok(result) => {
                    let reader_cause = socket_task_cause(result, "websocket reader task failed");
                    // A client Close can make a concurrent data write fail 客户端 Close 可能导致并发数据写入失败
                    if matches!(cause, DisconnectCause::TransportError { .. })
                        && matches!(reader_cause, DisconnectCause::ClientClosed { .. }) {
                        reader_cause
                    } else { cause }
                }
                Err(_) => {
                    abort_and_wait(inbound_task).await;
                    cause
                }
            }
        }
        result = &mut inbound_task => {
            // The reader ended first, so stop the writer promptly 读端先结束时立即停止写端
            abort_and_wait(outbound_task).await;
            socket_task_cause(result, "websocket reader task failed")
        }
    }
}

// Include sink-lock contention in the close-response deadline 关闭响应期限包含写端锁等待
pub(crate) async fn flush_close_reply<S>(
    sender: &Mutex<S>,
    timeout: Duration,
) -> std::result::Result<(), DisconnectCause>
where
    S: Sink<Message> + Unpin,
    S::Error: std::fmt::Display,
{
    match tokio::time::timeout(timeout, async { sender.lock().await.flush().await }).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => Err(DisconnectCause::TransportError {
            message: format!("websocket close flush failed: {error}"),
        }),
        Err(_) => Err(DisconnectCause::TransportError {
            message: "websocket close flush timed out".into(),
        }),
    }
}

// Cancelling the managed parent must not detach either socket half 取消托管父任务时不得遗留任一 socket 子任务
struct SocketTaskCancellation([tokio::task::AbortHandle; 2]);

impl Drop for SocketTaskCancellation {
    fn drop(&mut self) {
        for task in &self.0 {
            task.abort();
        }
    }
}

// Apply the same deadline to data and close-frame writes 对数据帧与关闭帧写入应用相同期限
pub(crate) async fn write_frame<S>(
    sender: &mut S,
    frame: OutboundFrame,
    timeout: Duration,
) -> std::result::Result<(), DisconnectCause>
where
    S: Sink<Message> + Unpin,
    S::Error: std::fmt::Display,
{
    let message =
        axum_message_from_frame(frame).map_err(|error| DisconnectCause::TransportError {
            message: error.to_string(),
        })?;
    match tokio::time::timeout(timeout, sender.send(message)).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => Err(DisconnectCause::TransportError {
            message: format!("websocket write failed: {error}"),
        }),
        Err(_) => Err(DisconnectCause::TransportError {
            message: "websocket write timed out".into(),
        }),
    }
}

// Cancellation and unwinding also count attempted writes 取消与栈展开也统计已尝试的写入
struct WriteAttempt<'a> {
    session: &'a Session,
    reported: bool,
}

impl Drop for WriteAttempt<'_> {
    fn drop(&mut self) {
        if !self.reported {
            self.session.record_transport_write(0, false);
        }
    }
}

// Report explicit writes through the same session-owned aggregate 通过会话共用聚合记录显式写入
pub(crate) async fn write_session_frame<S>(
    sender: &mut S,
    frame: OutboundFrame,
    timeout: Duration,
    session: &Session,
) -> std::result::Result<(), DisconnectCause>
where
    S: Sink<Message> + Unpin,
    S::Error: std::fmt::Display,
{
    let mut attempt = WriteAttempt {
        session,
        reported: false,
    };
    let bytes = frame.payload.len();
    let result = write_frame(sender, frame, timeout).await;
    session.record_transport_write(bytes, result.is_ok());
    attempt.reported = true;
    result
}

// Convert one WebSocket task result into a disconnect cause 将 WebSocket 任务结果转换为断开原因
fn socket_task_cause(
    result: std::result::Result<DisconnectCause, tokio::task::JoinError>,
    context: &str,
) -> DisconnectCause {
    result.unwrap_or_else(|error| DisconnectCause::TransportError {
        message: format!("{context}: {error}"),
    })
}

// Abort a socket task and observe its cancellation 取消 socket 任务并等待其完成取消
async fn abort_and_wait<T>(task: JoinHandle<T>) {
    task.abort();
    let _ = task.await;
}

// Convert an Axum close frame into a typed client cause 将 Axum 关闭帧转换为类型化客户端原因
fn client_close_cause(frame: Option<CloseFrame>) -> DisconnectCause {
    match frame {
        Some(frame) => DisconnectCause::ClientClosed {
            code: Some(frame.code),
            reason: (!frame.reason.is_empty()).then(|| frame.reason.to_string()),
        },
        None => DisconnectCause::ClientClosed {
            code: None,
            reason: None,
        },
    }
}

// Preserve typed queue failures raised while handling inbound messages 保留入站消息处理期间产生的类型化队列失败
fn inbound_error_cause(error: RustWingError) -> DisconnectCause {
    match error {
        RustWingError::QueueFull => DisconnectCause::OutboundQueueFull,
        RustWingError::SessionClosed => DisconnectCause::OutboundReceiverClosed,
        error => DisconnectCause::ApplicationError {
            message: error.to_string(),
        },
    }
}

// Handle one inbound Axum WebSocket message 处理一条入站 Axum WebSocket 消息
pub(crate) async fn handle_inbound_message<H>(
    context: AxumMessageContext,
    handler: &H,
    message: Message,
) -> Result<bool>
where
    H: AxumMessageHandler,
{
    // Read until the peer Close without dispatching new application work 继续读取对端 Close，但不再派发新的应用工作
    if context.session.is_closed() {
        return Ok(true);
    }
    match message {
        Message::Text(text) => handle_text_message(context, handler, text.to_string()).await,
        Message::Binary(bytes) => {
            context.session.check_inbound(bytes.len())?;
            // Binary frames count as activity before application handling 二进制帧在应用处理前计为活跃
            context.wing.touch(&context.session).await?;
            // Refresh may discover a newer owner and close this session 续期可能发现新的归属并关闭当前会话
            if context.session.is_closed() {
                return Ok(true);
            }
            handler.handle_binary(context, bytes.to_vec()).await?;
            Ok(true)
        }
        Message::Ping(bytes) | Message::Pong(bytes) => {
            context.session.check_inbound(bytes.len())?;
            // WebSocket control traffic keeps the session active WebSocket 控制帧会保持会话活跃
            context.wing.touch(&context.session).await?;
            Ok(true)
        }
        Message::Close(_) => Ok(false),
    }
}

// Handle text frames, including built-in heartbeat messages 处理文本帧，包括内置心跳消息
pub(crate) async fn handle_text_message<H>(
    context: AxumMessageContext,
    handler: &H,
    text: String,
) -> Result<bool>
where
    H: AxumMessageHandler,
{
    if context.session.is_closed() {
        return Ok(true);
    }
    context.session.check_inbound(text.len())?;
    // Try the RustWing protocol path before handing text to the application 先尝试 RustWing 协议路径再交给应用
    if let Ok(message) = serde_json::from_str::<WsMessage>(&text) {
        if is_heartbeat_message(&message) {
            if message.version != DEFAULT_PROTOCOL_VERSION {
                return Err(RustWingError::UnsupportedProtocolVersion(message.version));
            }
            let ack = context
                .wing
                .handle_heartbeat(&context.session, heartbeat_client_time(&message))
                .await?;
            if context.session.is_closed() {
                return Ok(true);
            }
            let ack_message = WsMessage {
                version: message.version,
                message_type: MessageType::HeartbeatAck,
                event: Some(HEARTBEAT_EVENT.into()),
                request_id: message.request_id,
                trace_id: message.trace_id,
                seq: message.seq,
                client_time: message.client_time,
                code: None,
                message: None,
                server_time: Some(now_millis()),
                data: Some(serde_json::to_value(ack)?),
            };
            context.session.enqueue(ack_message.to_text_frame()?)?;
            return Ok(true);
        }
    }

    // Non-heartbeat text counts as activity before application handling 非心跳文本在应用处理前计为活跃
    context.wing.touch(&context.session).await?;
    // Do not dispatch a frame whose refresh has already fenced this session 不再派发续期时已被隔离的会话消息
    if context.session.is_closed() {
        return Ok(true);
    }
    handler.handle_text(context, text).await?;
    Ok(true)
}

// Convert a RustWing outbound frame into an Axum WebSocket message 转换 RustWing 出站帧为 Axum WebSocket 消息
pub(crate) fn axum_message_from_frame(frame: OutboundFrame) -> Result<Message> {
    frame.validate()?;
    Ok(match frame.kind {
        FrameKind::Text => Message::Text(
            String::from_utf8(frame.payload)
                .map_err(|_| RustWingError::InvalidFrame("text must be UTF-8"))?
                .into(),
        ),
        FrameKind::Binary => Message::Binary(frame.payload.into()),
        FrameKind::Ping => Message::Ping(frame.payload.into()),
        FrameKind::Pong => Message::Pong(frame.payload.into()),
        FrameKind::Close => Message::Close(Some(CloseFrame {
            code: close_code::NORMAL,
            reason: String::from_utf8(frame.payload)
                .map_err(|_| RustWingError::InvalidFrame("close reason must be UTF-8"))?
                .into(),
        })),
    })
}

// Detect whether a protocol message is a heartbeat 判断协议消息是否为心跳
fn is_heartbeat_message(message: &WsMessage) -> bool {
    message.message_type == MessageType::Heartbeat
        || message.event.as_deref() == Some(HEARTBEAT_EVENT)
}

// Extract the client heartbeat timestamp from a message 从消息中提取客户端心跳时间
pub(crate) fn heartbeat_client_time(message: &WsMessage) -> Option<i64> {
    message
        .data
        .clone()
        .and_then(|data| serde_json::from_value::<HeartbeatData>(data).ok())
        .and_then(|data| data.client_time)
        .or(message.client_time)
}
