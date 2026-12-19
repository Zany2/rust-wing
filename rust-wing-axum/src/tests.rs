use axum::body::{Body, to_bytes};
use axum::http::{Method, Request};
use rust_wing_core::cluster::NoopPublisher;
use rust_wing_core::{
    Cluster, ClusterConfig, ConnectionPolicy, DisconnectCause, FrameKind, MemoryPresenceStore,
    RustWingConfig,
};
use serde_json::json;
use tokio::sync::oneshot;
use tower::ServiceExt;

use super::*;

// Readiness exposes intentional draining without declaring the process dead 就绪检查展示主动摘流，不将进程判断为死亡
#[tokio::test]
async fn draining_readiness_is_unavailable_while_liveness_remains_available() {
    let wing = RustWing::new(RustWingConfig::default().with_maintenance_enabled(false));
    let app = send_api_router_unprotected(wing.clone());
    wing.start_draining();
    let ready = app
        .clone()
        .oneshot(get_request("/health/ready"))
        .await
        .unwrap();
    assert_eq!(ready.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(response_json(ready).await["status"], "draining");
    assert_eq!(
        app.oneshot(get_request("/health/live"))
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    wing.shutdown().await.unwrap();
}

// Text frames preserve their UTF-8 payload 文本帧会保留 UTF-8 负载
#[test]
fn text_frame_converts_to_axum_message() {
    let message = axum_message_from_frame(OutboundFrame::text("hello")).unwrap();

    assert!(matches!(message, Message::Text(text) if text == "hello"));
}

// Binary frames preserve their raw payload 二进制帧会保留原始负载
#[test]
fn binary_frame_converts_to_axum_message() {
    let message = axum_message_from_frame(OutboundFrame::binary([1, 2, 3])).unwrap();

    assert!(matches!(message, Message::Binary(bytes) if bytes.as_ref() == [1, 2, 3]));
}

// Ping frames become WebSocket ping control frames Ping 帧会转换成 WebSocket Ping 控制帧
#[test]
fn ping_frame_converts_to_axum_message() {
    let message = axum_message_from_frame(OutboundFrame::ping([1, 2, 3])).unwrap();

    assert!(matches!(message, Message::Ping(bytes) if bytes.as_ref() == [1, 2, 3]));
}

// Conversion refuses invalid wire payloads 转换拒绝非法线上负载
#[test]
fn conversion_rejects_invalid_wire_frames() {
    for frame in [
        OutboundFrame::text(vec![0xff]),
        OutboundFrame::ping(vec![0; 126]),
        OutboundFrame::close("x".repeat(124)),
    ] {
        assert!(axum_message_from_frame(frame).is_err());
    }
}

// Unknown built-in versions cannot refresh liveness or generate acknowledgements 未知内置版本不得刷新活跃状态或生成确认
#[tokio::test]
async fn heartbeat_version_is_checked_before_activity() {
    let wing = RustWing::new(RustWingConfig::default().with_maintenance_enabled(false));
    let mut accepted = wing.accept_user("alice").await.unwrap();
    let result = handle_text_message(
        AxumMessageContext {
            wing: wing.clone(),
            session: accepted.session.clone(),
        },
        &NoopAxumMessageHandler,
        json!({"version": 99, "type": "heartbeat", "client_time": 42}).to_string(),
    )
    .await;
    assert!(matches!(
        result,
        Err(rust_wing_core::RustWingError::UnsupportedProtocolVersion(
            99
        ))
    ));
    assert_eq!(accepted.session.snapshot().last_heartbeat_time, 0);
    assert!(accepted.outbound.try_recv().is_err());
    // Application protocol versions remain application-owned 应用协议版本仍由应用处理
    handle_text_message(
        AxumMessageContext {
            wing: wing.clone(),
            session: accepted.session.clone(),
        },
        &NoopAxumMessageHandler,
        json!({"version": 99, "type": "event", "event": "business"}).to_string(),
    )
    .await
    .unwrap();
    wing.shutdown().await.unwrap();
}

// Heartbeat acknowledgements use the same aggregate as direct application enqueues 心跳确认与应用直接入队使用同一聚合
#[tokio::test]
async fn heartbeat_acknowledgements_are_counted_once() {
    let wing = RustWing::new(RustWingConfig::default().with_maintenance_enabled(false));
    let mut accepted = wing.accept_user("alice").await.unwrap();
    let heartbeat = json!({"type":"heartbeat","client_time":42}).to_string();
    handle_text_message(
        AxumMessageContext {
            wing: wing.clone(),
            session: accepted.session.clone(),
        },
        &NoopAxumMessageHandler,
        heartbeat.clone(),
    )
    .await
    .unwrap();
    let ack = accepted.outbound.recv().await.unwrap();
    let stats = wing.stats_snapshot().unwrap();
    assert_eq!(stats.inbound_frames_accepted_total, 1);
    assert_eq!(stats.inbound_bytes_accepted_total, heartbeat.len() as u64);
    assert_eq!(stats.outbound_frames_enqueued_total, 1);
    assert_eq!(
        stats.outbound_bytes_enqueued_total,
        ack.payload.len() as u64
    );
    assert_eq!(stats.outbound_frames_written_total, 0);
    wing.shutdown().await.unwrap();
}

// Heartbeat timestamp prefers structured data 心跳时间优先使用结构化数据
#[tokio::test]
async fn heartbeat_time_prefers_data_payload() {
    let message = WsMessage {
        version: 1,
        message_type: MessageType::Heartbeat,
        event: Some(HEARTBEAT_EVENT.into()),
        request_id: None,
        trace_id: None,
        seq: None,
        client_time: Some(1),
        code: None,
        message: None,
        server_time: None,
        data: Some(json!({ "client_time": 42 })),
    };

    let wing = RustWing::new(RustWingConfig::default());
    let mut accepted = wing.accept_user("alice").await.unwrap();
    handle_text_message(
        AxumMessageContext {
            wing: wing.clone(),
            session: accepted.session.clone(),
        },
        &NoopAxumMessageHandler,
        serde_json::to_string(&message).unwrap(),
    )
    .await
    .unwrap();
    let frame = accepted.outbound.try_recv().unwrap();
    let ack: WsMessage = serde_json::from_slice(&frame.payload).unwrap();
    assert_eq!(ack.client_time, Some(1));
    assert_eq!(ack.data.unwrap()["client_heartbeat_time"], 42);
    wing.shutdown().await.unwrap();
}

// Heartbeat messages still receive built-in acknowledgements 心跳消息仍会收到内置确认响应
#[tokio::test]
async fn heartbeat_message_returns_ack_frame() {
    let wing = RustWing::new(RustWingConfig::default());
    let mut accepted = wing.accept_user("alice").await.unwrap();
    let context = AxumMessageContext {
        wing,
        session: accepted.session.clone(),
    };
    let heartbeat = WsMessage {
        version: 1,
        message_type: MessageType::Heartbeat,
        event: Some(HEARTBEAT_EVENT.into()),
        request_id: Some("request-1".into()),
        trace_id: None,
        seq: None,
        client_time: Some(42),
        code: None,
        message: None,
        server_time: None,
        data: None,
    };

    let handled = handle_text_message(
        context,
        &NoopAxumMessageHandler,
        serde_json::to_string(&heartbeat).unwrap(),
    )
    .await
    .unwrap();
    let frame = accepted.outbound.recv().await.unwrap();
    let ack: WsMessage = serde_json::from_slice(&frame.payload).unwrap();

    assert!(handled);
    assert_eq!(frame.kind, FrameKind::Text);
    assert_eq!(ack.message_type, MessageType::HeartbeatAck);
    assert_eq!(ack.event.as_deref(), Some(HEARTBEAT_EVENT));
    assert_eq!(ack.request_id.as_deref(), Some("request-1"));
    assert_eq!(ack.data.unwrap()["client_heartbeat_time"], 42);
}

// Auth context exposes the raw query string 认证上下文会暴露原始查询字符串
#[test]
fn auth_context_exposes_query() {
    let context = AxumAuthContext {
        headers: HeaderMap::new(),
        uri: "/ws?token=abc".parse().unwrap(),
    };

    assert_eq!(context.query(), Some("token=abc"));
}

// Auth errors convert into HTTP responses 认证错误会转换为 HTTP 响应
#[test]
fn auth_error_converts_to_response() {
    let response = AxumAuthError::unauthorized("missing token").into_response();

    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

// Backend details must not cross the authentication HTTP boundary 后端细节不能穿过认证 HTTP 边界
#[tokio::test]
async fn auth_server_errors_hide_internal_details() {
    let response = AxumAuthError {
        status: StatusCode::SERVICE_UNAVAILABLE,
        message: "private-backend-address-and-token".into(),
    }
    .into_response();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = to_bytes(response.into_body(), 1024).await.unwrap();
    assert_eq!(
        std::str::from_utf8(&body).unwrap(),
        "authentication unavailable"
    );
}

// Missing configuration and ambiguous credentials cannot authorize delivery 缺失配置和歧义凭据不能授权投递
#[tokio::test]
async fn api_key_guard_rejects_empty_keys_and_duplicate_headers() {
    let wing = RustWing::new(RustWingConfig::default().with_maintenance_enabled(false));
    let mut accepted = wing.accept_user("alice").await.unwrap();
    let empty = send_api_router(wing.clone(), ApiKeySendApiGuard::new(""));
    let response = empty
        .oneshot(json_request_with_api_key(
            "/send/user",
            json!({"user_id":"alice","message":"blocked"}),
            "",
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = to_bytes(response.into_body(), 1024).await.unwrap();
    assert_eq!(
        std::str::from_utf8(&body).unwrap(),
        "authentication unavailable"
    );
    let guard = ApiKeySendApiGuard::new("private-api-key");
    assert!(!format!("{guard:?}").contains("private-api-key"));
    let app = send_api_router(wing.clone(), guard);
    let mut request = json_request_with_api_key(
        "/send/user",
        json!({"user_id":"alice","message":"blocked"}),
        "private-api-key",
    );
    request
        .headers_mut()
        .append("x-api-key", "private-api-key".parse().unwrap());
    assert_eq!(
        app.oneshot(request).await.unwrap().status(),
        StatusCode::BAD_REQUEST
    );
    assert!(accepted.outbound.try_recv().is_err());
    wing.shutdown().await.unwrap();
}

// Authorization deadlines apply to both delivery and diagnostic routes 授权期限同时约束投递和诊断路由
#[tokio::test]
async fn management_guard_timeouts_cancel_without_delivery() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    struct Attempt(Arc<AtomicUsize>);
    impl Drop for Attempt {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    struct Stalled(Arc<AtomicUsize>);
    #[async_trait]
    impl AxumSendApiGuard for Stalled {
        async fn authorize(&self, _headers: &HeaderMap) -> Result<(), AxumAuthError> {
            let _attempt = Attempt(self.0.clone());
            std::future::pending().await
        }
    }
    let cancelled = Arc::new(AtomicUsize::new(0));
    let wing = RustWing::new(RustWingConfig::default().with_maintenance_enabled(false));
    let mut accepted = wing.accept_user("alice").await.unwrap();
    let app = send_api_router(wing.clone(), Stalled(cancelled.clone()));
    let responses = tokio::time::timeout(std::time::Duration::from_secs(12), async {
        tokio::join!(
            app.clone().oneshot(json_request(
                "/send/user",
                json!({"user_id":"alice","message":"blocked"})
            )),
            app.oneshot(get_request("/metrics")),
        )
    })
    .await
    .unwrap();
    for response in [responses.0.unwrap(), responses.1.unwrap()] {
        assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        assert_eq!(
            std::str::from_utf8(&body).unwrap(),
            "authentication unavailable"
        );
    }
    assert_eq!(cancelled.load(Ordering::Relaxed), 2);
    assert!(accepted.outbound.try_recv().is_err());
    wing.shutdown().await.unwrap();
}

// Reader task is cancelled when the writer task exits first 写任务先退出时读任务会被取消
#[tokio::test]
async fn writer_exit_cancels_reader_task() {
    let outbound_task = tokio::spawn(async {
        DisconnectCause::TransportError {
            message: "writer stopped".into(),
        }
    });
    let (cancelled_tx, cancelled_rx) = oneshot::channel();
    let inbound_task = tokio::spawn(async move {
        let _guard = CancelNotify(cancelled_tx);
        std::future::pending::<DisconnectCause>().await
    });

    wait_for_socket_tasks(
        outbound_task,
        inbound_task,
        std::time::Duration::from_millis(10),
    )
    .await;

    assert!(cancelled_rx.await.is_ok());
}

// Writer task is cancelled when the reader task exits first 读任务先退出时写任务会被取消
#[tokio::test]
async fn reader_exit_cancels_writer_task() {
    let (cancelled_tx, cancelled_rx) = oneshot::channel();
    let outbound_task = tokio::spawn(async move {
        let _guard = CancelNotify(cancelled_tx);
        std::future::pending::<DisconnectCause>().await
    });
    let inbound_task = tokio::spawn(async {
        DisconnectCause::ClientClosed {
            code: None,
            reason: None,
        }
    });

    wait_for_socket_tasks(
        outbound_task,
        inbound_task,
        std::time::Duration::from_millis(10),
    )
    .await;

    assert!(cancelled_rx.await.is_ok());
}

// Send API delivers to default-system users 发送接口会投递给默认连接体系用户
#[tokio::test]
async fn send_api_delivers_to_default_user() {
    let wing = RustWing::new(
        RustWingConfig::default().with_default_connection_policy(ConnectionPolicy::MultiSession),
    );
    let mut accepted = wing.accept_user("alice").await.unwrap();
    let app = send_api_router_unprotected(wing);
    let request = json!({
        "user_id": "alice",
        "message": "hello"
    });

    let response = app
        .oneshot(json_request("/send/user", request))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let payload = response_json(response).await;
    assert_eq!(
        payload,
        json!({
            "delivered": 1,
            "local_sessions": 1,
            "remote_nodes": 0,
            "remote_failures": 0
        })
    );
    let frame = accepted.outbound.recv().await.unwrap();
    assert_eq!(frame.payload, b"hello");
}

// Send API guard can reject external callers 发送接口保护器可以拒绝外部调用方
#[tokio::test]
async fn send_api_guard_can_reject_request() {
    let wing = RustWing::new(RustWingConfig::default());
    let app = send_api_router(wing, RejectGuard);

    let response = app
        .clone()
        .oneshot(json_request(
            "/send/user",
            json!({ "user_id": "alice", "message": "hello" }),
        ))
        .await
        .unwrap();
    let disconnect_response = app
        .oneshot(json_request(
            "/disconnect/user",
            json!({ "user_id": "alice", "reason": "test" }),
        ))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(disconnect_response.status(), StatusCode::UNAUTHORIZED);
}

// System path overrides the request connection type 体系路径会覆盖请求体中的连接体系
#[tokio::test]
async fn api_key_send_api_guard_checks_header() {
    let wing = RustWing::new(RustWingConfig::default());
    let app = send_api_router(wing, ApiKeySendApiGuard::new("secret"));
    let request = json_request_with_api_key(
        "/send/user",
        json!({ "user_id": "alice", "message": "hello" }),
        "secret",
    );

    let ok = app.clone().oneshot(request).await.unwrap();
    let missing = app
        .clone()
        .oneshot(json_request(
            "/send/user",
            json!({ "user_id": "alice", "message": "hello" }),
        ))
        .await
        .unwrap();
    let wrong = app
        .oneshot(json_request_with_api_key(
            "/send/user",
            json!({ "user_id": "alice", "message": "hello" }),
            "wrong",
        ))
        .await
        .unwrap();

    assert_eq!(ok.status(), StatusCode::OK);
    assert_eq!(missing.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(wrong.status(), StatusCode::FORBIDDEN);
}

// System path overrides the request connection type 体系路径会覆盖请求体中的连接体系
#[tokio::test]
async fn send_api_system_path_targets_connection_type() {
    let wing = RustWing::new(
        RustWingConfig::default().with_connection_policy("game", ConnectionPolicy::MultiSession),
    );
    let mut accepted = wing
        .accept(Identity::new("game", "alice").with_client("browser"))
        .await
        .unwrap();
    let app = send_api_router_unprotected(wing);

    let response = app
        .oneshot(json_request(
            "/systems/game/send/user",
            json!({
                "connection_type": "admin",
                "user_id": "alice",
                "message": "game notice"
            }),
        ))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let frame = accepted.outbound.recv().await.unwrap();
    assert_eq!(frame.payload, b"game notice");
}

// Disconnect API removes default-system user sessions 断开接口会移除默认连接体系用户会话
#[tokio::test]
async fn disconnect_api_removes_default_user() {
    let wing = RustWing::new(
        RustWingConfig::default().with_default_connection_policy(ConnectionPolicy::MultiSession),
    );
    let mut first = wing.accept_user("alice").await.unwrap();
    let mut second = wing.accept_user("alice").await.unwrap();
    let app = send_api_router_unprotected(wing);

    let response = app
        .oneshot(json_request(
            "/disconnect/user",
            json!({ "user_id": "alice", "reason": "logout" }),
        ))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let payload = response_json(response).await;
    assert_eq!(payload["local_sessions"], 2);
    assert_eq!(payload["remote_failures"], 0);
    assert_eq!(first.outbound.recv().await.unwrap().kind, FrameKind::Close);
    assert_eq!(second.outbound.recv().await.unwrap().kind, FrameKind::Close);
}

// Disconnect system path overrides the request connection type 断开体系路径会覆盖请求体中的连接体系
#[tokio::test]
async fn disconnect_api_system_path_targets_connection_type() {
    let wing = RustWing::new(
        RustWingConfig::default().with_connection_policy("game", ConnectionPolicy::MultiSession),
    );
    let mut accepted = wing
        .accept(Identity::new("game", "alice").with_client("browser"))
        .await
        .unwrap();
    let app = send_api_router_unprotected(wing);

    let response = app
        .oneshot(json_request(
            "/systems/game/disconnect/user",
            json!({
                "connection_type": "admin",
                "user_id": "alice",
                "reason": "kick"
            }),
        ))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let payload = response_json(response).await;
    assert_eq!(payload["local_sessions"], 1);
    assert_eq!(
        accepted.outbound.recv().await.unwrap().kind,
        FrameKind::Close
    );
}

// Stats API reports local runtime counters 统计接口会返回本地运行计数
#[tokio::test]
async fn stats_api_reports_runtime_snapshot() {
    let wing = RustWing::new(
        RustWingConfig::default().with_default_connection_policy(ConnectionPolicy::MultiSession),
    );
    let node_id = wing.config().node_id.as_str().to_owned();
    let _first = wing.accept_user("alice").await.unwrap();
    let _second = wing.accept_user("alice").await.unwrap();
    wing.send_to_user("alice", OutboundFrame::text("stats"))
        .await
        .unwrap();
    let app = send_api_router_unprotected(wing);

    let response = app.oneshot(get_request("/stats")).await.unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let payload = response_json(response).await;
    assert_eq!(payload["node_id"], node_id);
    assert_eq!(payload["local_connections"], 2);
    assert_eq!(payload["local_users"], 1);
    assert_eq!(payload["outbound_frames_enqueued_total"], 2);
}

// Cluster status API reports routes 集群状态接口会返回路由
#[tokio::test]
async fn cluster_status_api_reports_routes() {
    let cluster = Cluster::new(MemoryPresenceStore::new(), NoopPublisher);
    let wing = RustWing::with_cluster_checked(
        RustWingConfig {
            cluster: ClusterConfig {
                enabled: true,
                ..ClusterConfig::default()
            },
            ..RustWingConfig::default()
        },
        Some(cluster),
    )
    .await
    .unwrap();
    let accepted = wing
        .accept(Identity::new("default", "alice").with_client("browser"))
        .await
        .unwrap();
    let app = send_api_router_unprotected(wing);

    let nodes = app
        .clone()
        .oneshot(get_request("/cluster/nodes"))
        .await
        .unwrap();
    let routes = app
        .clone()
        .oneshot(get_request("/cluster/routes"))
        .await
        .unwrap();
    let system_routes = app
        .oneshot(get_request("/systems/default/routes"))
        .await
        .unwrap();

    assert_eq!(nodes.status(), StatusCode::OK);
    assert_eq!(routes.status(), StatusCode::OK);
    assert_eq!(system_routes.status(), StatusCode::OK);
    let route_payload = response_json(routes).await;
    assert_eq!(route_payload.as_array().unwrap().len(), 1);
    assert_eq!(
        route_payload[0]["session_id"],
        accepted.session.id().as_str()
    );
    let system_payload = response_json(system_routes).await;
    assert_eq!(system_payload, route_payload);
}

// Cluster status API uses the same guard as send APIs 集群状态接口复用发送接口保护器
#[tokio::test]
async fn cluster_status_api_guard_can_reject_request() {
    let wing = RustWing::new(RustWingConfig::default());
    let app = send_api_router(wing, RejectGuard);

    let response = app.oneshot(get_request("/cluster/routes")).await.unwrap();

    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

// Sends a signal when dropped by task cancellation 任务取消触发丢弃时发送信号
struct CancelNotify(oneshot::Sender<()>);

impl Drop for CancelNotify {
    fn drop(&mut self) {
        let (replacement, _rx) = oneshot::channel();
        let sender = std::mem::replace(&mut self.0, replacement);
        let _ = sender.send(());
    }
}

// Guard that rejects every request 拒绝全部请求的保护器
struct RejectGuard;

#[async_trait]
impl AxumSendApiGuard for RejectGuard {
    // Reject the request with unauthorized 拒绝请求并返回未授权
    async fn authorize(&self, _headers: &HeaderMap) -> std::result::Result<(), AxumAuthError> {
        Err(AxumAuthError::unauthorized("no"))
    }
}

fn json_request(path: &str, body: serde_json::Value) -> Request<Body> {
    Request::builder()
        .method(Method::POST)
        .uri(path)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap()
}

fn json_request_with_api_key(path: &str, body: serde_json::Value, api_key: &str) -> Request<Body> {
    Request::builder()
        .method(Method::POST)
        .uri(path)
        .header("content-type", "application/json")
        .header("x-api-key", api_key)
        .body(Body::from(body.to_string()))
        .unwrap()
}

fn get_request(path: &str) -> Request<Body> {
    Request::builder()
        .method(Method::GET)
        .uri(path)
        .body(Body::empty())
        .unwrap()
}

async fn response_json(response: Response) -> serde_json::Value {
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

// Data and close writes share a deadline even when the sink never flushes 数据帧与关闭帧在写端始终无法刷出时也受期限约束
#[tokio::test]
async fn blocked_socket_writes_time_out() {
    for frame in [
        OutboundFrame::text("hello"),
        OutboundFrame::close("shutdown"),
    ] {
        let mut sink = Box::pin(futures_util::sink::unfold((), |_, _: Message| {
            std::future::pending::<std::result::Result<(), std::io::Error>>()
        }));
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            crate::websocket::write_frame(&mut sink, frame, std::time::Duration::from_millis(10)),
        )
        .await
        .unwrap();
        assert!(
            matches!(result, Err(DisconnectCause::TransportError { message }) if message.contains("timed out"))
        );
    }
}

// Write completion, errors, timeouts and cancellation are recorded exactly once 写入完成、错误、超时和取消均精确计数
#[tokio::test]
async fn transport_write_metrics_cover_every_exit() {
    use std::future::Future;
    let wing = RustWing::new(RustWingConfig::default().with_maintenance_enabled(false));
    let accepted = wing.accept_user("alice").await.unwrap();
    let session = &accepted.session;
    let mut sink = futures_util::sink::drain();
    crate::websocket::write_session_frame(
        &mut sink,
        OutboundFrame::text("hello"),
        std::time::Duration::from_secs(1),
        session,
    )
    .await
    .unwrap();
    let mut failing = Box::pin(futures_util::sink::unfold((), |_, _: Message| async {
        Err::<(), _>(std::io::Error::other("failed"))
    }));
    assert!(
        crate::websocket::write_session_frame(
            &mut failing,
            OutboundFrame::text("hello"),
            std::time::Duration::from_secs(1),
            session
        )
        .await
        .is_err()
    );
    let mut blocked = Box::pin(futures_util::sink::unfold((), |_, _: Message| {
        std::future::pending::<std::result::Result<(), std::io::Error>>()
    }));
    assert!(
        crate::websocket::write_session_frame(
            &mut blocked,
            OutboundFrame::text("hello"),
            std::time::Duration::from_millis(10),
            session
        )
        .await
        .is_err()
    );
    let mut cancelled_sink = Box::pin(futures_util::sink::unfold((), |_, _: Message| {
        std::future::pending::<std::result::Result<(), std::io::Error>>()
    }));
    let mut writing = Box::pin(crate::websocket::write_session_frame(
        &mut cancelled_sink,
        OutboundFrame::text("hello"),
        std::time::Duration::from_secs(1),
        session,
    ));
    std::future::poll_fn(|cx| {
        assert!(writing.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    drop(writing);
    let stats = wing.stats_snapshot().unwrap();
    assert_eq!(stats.outbound_frames_written_total, 1);
    assert_eq!(stats.outbound_bytes_written_total, 5);
    assert_eq!(stats.outbound_write_failures_total, 3);
    assert_eq!(stats.outbound_frames_enqueued_total, 0);
    wing.shutdown().await.unwrap();
}

// Cancelling the parent observes cancellation of both socket children 取消父任务会取消两个 socket 子任务
#[tokio::test]
async fn cancelled_socket_parent_aborts_both_children() {
    let (writer_tx, writer_rx) = oneshot::channel();
    let (reader_tx, reader_rx) = oneshot::channel();
    let writer_guard = CancelNotify(writer_tx);
    let reader_guard = CancelNotify(reader_tx);
    let writer = tokio::spawn(async move {
        let _guard = writer_guard;
        std::future::pending::<DisconnectCause>().await
    });
    let reader = tokio::spawn(async move {
        let _guard = reader_guard;
        std::future::pending::<DisconnectCause>().await
    });
    let started = std::sync::Arc::new(tokio::sync::Notify::new());
    let parent_started = started.clone();
    let parent = tokio::spawn(async move {
        parent_started.notify_one();
        wait_for_socket_tasks(writer, reader, std::time::Duration::from_millis(10)).await
    });
    started.notified().await;
    parent.abort();
    let _ = parent.await;
    tokio::time::timeout(std::time::Duration::from_secs(1), writer_rx)
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(1), reader_rx)
        .await
        .unwrap()
        .unwrap();
}

// Client system routes honor the path and isolate both client slots and connection systems 客户端体系路由遵循路径并隔离客户端槽位与连接体系
#[tokio::test]
async fn send_api_system_client_path_isolates_targets() {
    let wing = RustWing::new(RustWingConfig::default());
    let mut game_browser = wing
        .accept(Identity::new("game:ranked", "用户:一").with_client("browser"))
        .await
        .unwrap();
    let mut game_phone = wing
        .accept(Identity::new("game:ranked", "用户:一").with_client("phone"))
        .await
        .unwrap();
    let mut admin_browser = wing
        .accept(Identity::new("admin", "用户:一").with_client("browser"))
        .await
        .unwrap();
    let mut default_browser = wing.accept_client("用户:一", "browser").await.unwrap();
    let mut other_user = wing
        .accept(Identity::new("game:ranked", "其他用户").with_client("browser"))
        .await
        .unwrap();
    let app = crate::send_api_router(wing.clone(), crate::ApiKeySendApiGuard::new("secret"));
    let response = app.oneshot(json_request_with_api_key("/systems/game%3Aranked/send/client", json!({
        "connection_type": "admin", "user_id": "用户:一", "client_id": "browser", "message": "ranked notice"
    }), "secret")).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response_json(response).await["local_sessions"], 1);
    assert_eq!(
        game_browser.outbound.recv().await.unwrap().payload,
        b"ranked notice"
    );
    assert!(game_phone.outbound.try_recv().is_err());
    assert!(admin_browser.outbound.try_recv().is_err());
    assert!(default_browser.outbound.try_recv().is_err());
    assert!(other_user.outbound.try_recv().is_err());
    wing.shutdown().await.unwrap();
}

// The new system client route keeps the send API guard and the None client slot 新体系客户端路由保留发送保护器与 None 客户端槽位语义
#[tokio::test]
async fn send_api_system_client_guard_and_default_slot() {
    let wing = RustWing::new(RustWingConfig::default());
    let mut default_slot = wing.accept(Identity::new("game", "alice")).await.unwrap();
    let mut browser = wing
        .accept(Identity::new("game", "alice").with_client("browser"))
        .await
        .unwrap();
    let app = crate::send_api_router(wing.clone(), crate::ApiKeySendApiGuard::new("secret"));
    let path = "/systems/game/send/client";
    let body = json!({ "user_id": "alice", "message": "default slot" });
    let missing = app
        .clone()
        .oneshot(json_request(path, body.clone()))
        .await
        .unwrap();
    let wrong = app
        .clone()
        .oneshot(json_request_with_api_key(path, body.clone(), "wrong"))
        .await
        .unwrap();
    assert_eq!(missing.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(wrong.status(), StatusCode::FORBIDDEN);
    assert!(default_slot.outbound.try_recv().is_err());
    let ok = app
        .oneshot(json_request_with_api_key(path, body, "secret"))
        .await
        .unwrap();
    assert_eq!(ok.status(), StatusCode::OK);
    assert_eq!(
        default_slot.outbound.recv().await.unwrap().payload,
        b"default slot"
    );
    assert!(browser.outbound.try_recv().is_err());
    wing.shutdown().await.unwrap();
}

// Close flushing includes time waiting for a busy writer 关闭刷出期限包含等待繁忙写端的时间
#[tokio::test]
async fn close_flush_lock_wait_is_bounded() {
    let sender = tokio::sync::Mutex::new(futures_util::sink::drain::<Message>());
    let _busy = sender.lock().await;
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        crate::websocket::flush_close_reply(&sender, std::time::Duration::from_millis(10)),
    )
    .await
    .unwrap();
    assert!(
        matches!(result, Err(DisconnectCause::TransportError { message }) if message.contains("timed out"))
    );
}

// A sink that cannot flush also obeys the close deadline 无法刷出的写端也须遵守关闭期限
#[tokio::test]
async fn close_flush_io_wait_is_bounded() {
    use futures_util::SinkExt;
    let mut sink = Box::pin(futures_util::sink::unfold((), |_, _: Message| {
        std::future::pending::<std::result::Result<(), std::io::Error>>()
    }));
    sink.feed(Message::Close(None)).await.unwrap();
    let sender = tokio::sync::Mutex::new(sink);
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        crate::websocket::flush_close_reply(&sender, std::time::Duration::from_millis(10)),
    )
    .await
    .unwrap();
    assert!(
        matches!(result, Err(DisconnectCause::TransportError { message }) if message.contains("timed out"))
    );
}

// A concurrent write rejected after closing must preserve the explicit client Close 并发写入因关闭被拒绝时须保留明确的客户端 Close
#[tokio::test]
async fn writer_error_preserves_client_close_during_grace() {
    let writer = tokio::spawn(async {
        DisconnectCause::TransportError {
            message: "write after close".into(),
        }
    });
    let reader = tokio::spawn(async {
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        DisconnectCause::ClientClosed {
            code: Some(1000),
            reason: Some("done".into()),
        }
    });
    let cause = wait_for_socket_tasks(writer, reader, std::time::Duration::from_secs(1)).await;
    assert!(matches!(
        cause,
        DisconnectCause::ClientClosed {
            code: Some(1000),
            ..
        }
    ));
}

// Closing sessions must not process new heartbeats while waiting for the peer Close 等待对端 Close 时，关闭中的会话不得继续处理新心跳
#[tokio::test]
async fn closing_session_skips_inbound_heartbeat() {
    let wing = RustWing::new(RustWingConfig::default().with_maintenance_enabled(false));
    let mut accepted = wing.accept_user("alice").await.unwrap();
    let heartbeat_time = accepted.session.snapshot().last_heartbeat_time;
    accepted.session.close("closing");
    let context = AxumMessageContext {
        wing: wing.clone(),
        session: accepted.session.clone(),
    };
    let handled = crate::websocket::handle_inbound_message(
        context,
        &NoopAxumMessageHandler,
        Message::Text(
            json!({ "type": "heartbeat", "client_time": 42 })
                .to_string()
                .into(),
        ),
    )
    .await
    .unwrap();
    assert!(handled);
    assert_eq!(
        accepted.session.snapshot().last_heartbeat_time,
        heartbeat_time
    );
    assert_eq!(
        accepted.outbound.recv().await.unwrap().kind,
        FrameKind::Close
    );
    assert!(accepted.outbound.try_recv().is_err());
    wing.shutdown().await.unwrap();
}

// Health probes stay queryable during dependency degradation and observe recovery 健康探针在依赖降级时仍可查询并观察恢复
#[tokio::test]
async fn health_routes_distinguish_liveness_and_readiness() {
    let wing = RustWing::new(RustWingConfig::default().with_maintenance_enabled(false));
    let app = send_api_router_unprotected(wing.clone());
    assert_eq!(
        app.clone()
            .oneshot(get_request("/health/ready"))
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    wing.set_node_subscriber_ready(false);
    let live = app
        .clone()
        .oneshot(get_request("/health/live"))
        .await
        .unwrap();
    let ready = app
        .clone()
        .oneshot(get_request("/health/ready"))
        .await
        .unwrap();
    assert_eq!(live.status(), StatusCode::OK);
    assert_eq!(ready.status(), StatusCode::SERVICE_UNAVAILABLE);
    let health = response_json(ready).await;
    assert_eq!(health["status"], "degraded");
    assert_eq!(health["node_subscriber_ready"], false);
    assert_eq!(health["node_lease_healthy"], true);
    let local = app
        .clone()
        .oneshot(get_request("/stats/local"))
        .await
        .unwrap();
    assert_eq!(local.status(), StatusCode::OK);
    assert_eq!(response_json(local).await["pending_presence_cleanup"], 0);
    wing.set_node_subscriber_ready(true);
    let ready = app
        .clone()
        .oneshot(get_request("/health/ready"))
        .await
        .unwrap();
    assert_eq!(ready.status(), StatusCode::OK);
    assert_eq!(response_json(ready).await["node_subscriber_ready"], true);
    wing.shutdown().await.unwrap();
    let ready = app
        .clone()
        .oneshot(get_request("/health/ready"))
        .await
        .unwrap();
    assert_eq!(ready.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(response_json(ready).await["status"], "stopped");
    assert_eq!(
        app.oneshot(get_request("/health/live"))
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
}

// New health and local diagnostic routes share the existing API-key guard 新健康与本地诊断接口共用现有 API Key 保护器
#[tokio::test]
async fn health_and_local_stats_routes_require_authorization() {
    let wing = RustWing::new(RustWingConfig::default().with_maintenance_enabled(false));
    let app = send_api_router(wing.clone(), ApiKeySendApiGuard::new("secret"));
    for path in ["/health/live", "/health/ready", "/stats/local", "/metrics"] {
        let missing = app.clone().oneshot(get_request(path)).await.unwrap();
        assert_eq!(missing.status(), StatusCode::UNAUTHORIZED);
        let wrong = Request::builder()
            .uri(path)
            .header("x-api-key", "wrong")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            app.clone().oneshot(wrong).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );
        let valid = Request::builder()
            .uri(path)
            .header("x-api-key", "secret")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            app.clone().oneshot(valid).await.unwrap().status(),
            StatusCode::OK
        );
    }
    wing.shutdown().await.unwrap();
}

// Exported counters retain queue semantics without turning identifiers into labels 导出计数保留队列语义，不将标识转换为标签
#[tokio::test]
async fn metrics_export_local_values_and_fixed_labels() {
    let wing = RustWing::new(
        RustWingConfig::default()
            .with_maintenance_enabled(false)
            .with_write_queue_capacity(1)
            .with_node_id("private-node-label"),
    );
    let _accepted = wing.accept_user("private-user-label").await.unwrap();
    wing.send_to_user("private-user-label", OutboundFrame::text("private-payload"))
        .await
        .unwrap();
    let app = send_api_router_unprotected(wing.clone());
    let response = app.clone().oneshot(get_request("/metrics")).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()["content-type"],
        "text/plain; version=0.0.4; charset=utf-8"
    );
    let body = to_bytes(response.into_body(), 32 * 1024).await.unwrap();
    let text = std::str::from_utf8(&body).unwrap();
    let stats = serde_json::to_value(wing.stats_snapshot().unwrap()).unwrap();
    for (name, value) in stats.as_object().unwrap() {
        if value.is_number() && !["cluster_nodes", "cluster_routes"].contains(&name.as_str()) {
            assert!(
                text.lines()
                    .any(|line| line == format!("rust_wing_{name} {value}")),
                "missing {name}"
            );
        }
    }
    assert!(text.contains("# TYPE rust_wing_local_connections gauge\n"));
    assert!(text.contains("# TYPE rust_wing_outbound_frames_enqueued_total counter\n"));
    assert!(text.contains("rust_wing_outbound_frames_enqueued_total 1\n"));
    assert!(text.contains("rust_wing_runtime_status{state=\"running\"} 1\n"));
    assert_eq!(
        text.lines()
            .filter(|line| line.starts_with("rust_wing_runtime_status{") && line.ends_with(" 1"))
            .count(),
        1
    );
    assert!(!text.contains("private-"));
    assert!(!text.contains("cluster_routes"));
    assert!(!text.contains("last_error"));
    wing.send_to_user("private-user-label", OutboundFrame::text("full"))
        .await
        .unwrap();
    let response = app.clone().oneshot(get_request("/metrics")).await.unwrap();
    let body = to_bytes(response.into_body(), 32 * 1024).await.unwrap();
    let text = std::str::from_utf8(&body).unwrap();
    assert!(text.contains("rust_wing_local_connections 0\n"));
    assert!(text.contains("rust_wing_local_users 0\n"));
    assert!(text.contains("rust_wing_outbound_queue_full_disconnects_total 1\n"));
    wing.start_draining();
    let response = app.clone().oneshot(get_request("/metrics")).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), 32 * 1024).await.unwrap();
    assert!(
        std::str::from_utf8(&body)
            .unwrap()
            .contains("rust_wing_runtime_status{state=\"draining\"} 1\n")
    );
    wing.shutdown().await.unwrap();
    let response = app.oneshot(get_request("/metrics")).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), 32 * 1024).await.unwrap();
    assert!(
        std::str::from_utf8(&body)
            .unwrap()
            .contains("rust_wing_runtime_status{state=\"stopped\"} 1\n")
    );
}

#[cfg(test)]
mod diagnostics_outage {
    use super::{
        NoopPublisher, get_request, json_request, response_json, send_api_router_unprotected,
    };
    use async_trait::async_trait;
    use axum::http::StatusCode;
    use rust_wing_core::{
        Cluster, ConnectionPolicy, ConnectionType, NodeId, NodeLease, PresenceStore, Result, Route,
        RouteClaim, RouteRefresh, RustWing, RustWingConfig, RustWingError, SessionId, UserId,
    };
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };
    use std::time::Duration;
    use tower::ServiceExt;

    // Fail external diagnostics independently from the local cached health 独立模拟外部诊断失败与本地缓存健康状态
    struct UnavailablePresence {
        fail_lease: Arc<AtomicBool>,
        queries: Arc<AtomicUsize>,
    }

    impl UnavailablePresence {
        fn unavailable(&self) -> RustWingError {
            self.queries.fetch_add(1, Ordering::Relaxed);
            RustWingError::Timeout("cluster status lookup")
        }
    }

    // HTTP failures expose exact local progress and preserve target isolation HTTP 故障暴露精确本地进度并保持目标隔离
    #[tokio::test]
    async fn send_routes_return_partial_delivery_on_lookup_failure() {
        for (system, path, expected) in [
            ("default", "/send/user", 2),
            ("default", "/send/client", 1),
            ("default", "/broadcast", 2),
            ("default", "/broadcast/all", 3),
            ("game", "/systems/game/send/user", 2),
            ("game", "/systems/game/send/client", 1),
            ("game", "/systems/game/broadcast", 2),
        ] {
            let wing = RustWing::with_cluster_checked(
                RustWingConfig::default()
                    .with_cluster_enabled(true)
                    .with_maintenance_enabled(false),
                Some(Cluster::new(
                    UnavailablePresence {
                        fail_lease: Arc::new(AtomicBool::new(false)),
                        queries: Arc::new(AtomicUsize::new(0)),
                    },
                    NoopPublisher,
                )),
            )
            .await
            .unwrap();
            let mut browser = wing
                .accept(rust_wing_core::Identity::new(system, "alice").with_client("browser"))
                .await
                .unwrap();
            let mut phone = wing
                .accept(rust_wing_core::Identity::new(system, "alice").with_client("phone"))
                .await
                .unwrap();
            let other = if system == "default" {
                "game"
            } else {
                "default"
            };
            let mut outside = wing
                .accept(rust_wing_core::Identity::new(other, "alice"))
                .await
                .unwrap();
            let app = send_api_router_unprotected(wing.clone());
            let response = app
                .oneshot(json_request(
                    path,
                    serde_json::json!({
                        "user_id": "alice",
                        "client_id": "browser",
                        "message": "hello"
                    }),
                ))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT, "{path}");
            assert_eq!(response.headers()["content-type"], "application/json");
            let payload = response_json(response).await;
            assert_eq!(payload["error"], "partial_delivery");
            assert_eq!(payload["report"]["local_sessions"], expected);
            assert_eq!(payload["report"]["delivered"], expected);
            assert_eq!(payload["report"]["remote_nodes"], 0);
            assert_eq!(payload["report"]["remote_failures"], 0);
            assert_eq!(browser.outbound.try_recv().unwrap().payload, b"hello");
            if expected >= 2 {
                assert_eq!(phone.outbound.try_recv().unwrap().payload, b"hello");
            }
            if expected == 3 {
                assert_eq!(outside.outbound.try_recv().unwrap().payload, b"hello");
            }
            assert!(browser.outbound.try_recv().is_err());
            assert!(phone.outbound.try_recv().is_err());
            assert!(outside.outbound.try_recv().is_err());
            wing.shutdown().await.unwrap();
        }
    }

    // A request without accepted frames keeps its original plain-text failure 未接受帧的请求保留原有纯文本错误
    #[tokio::test]
    async fn send_lookup_failure_without_recipient_keeps_original_response() {
        let wing = RustWing::with_cluster_checked(
            RustWingConfig::default()
                .with_cluster_enabled(true)
                .with_maintenance_enabled(false),
            Some(Cluster::new(
                UnavailablePresence {
                    fail_lease: Arc::new(AtomicBool::new(false)),
                    queries: Arc::new(AtomicUsize::new(0)),
                },
                NoopPublisher,
            )),
        )
        .await
        .unwrap();
        let response = send_api_router_unprotected(wing.clone())
            .oneshot(json_request(
                "/send/user",
                serde_json::json!({
                    "user_id": "missing", "message": "hello"
                }),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
        assert_eq!(
            response.headers()["content-type"],
            "text/plain; charset=utf-8"
        );
        wing.shutdown().await.unwrap();
    }

    // Count application work so a lost route cannot silently dispatch one last message 统计应用工作，防止路由丢失后悄悄派发最后一条消息
    #[derive(Default)]
    struct CountingHandler(AtomicUsize);

    #[async_trait]
    impl super::AxumMessageHandler for CountingHandler {
        async fn handle_text(
            &self,
            _context: super::AxumMessageContext,
            _text: String,
        ) -> Result<()> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }

        async fn handle_binary(
            &self,
            _context: super::AxumMessageContext,
            _bytes: Vec<u8>,
        ) -> Result<()> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    // Ownership loss during refresh must skip business callbacks and heartbeat acknowledgements 续期时丢失归属必须跳过业务回调与心跳确认
    #[tokio::test]
    async fn lost_route_skips_inbound_dispatch() {
        let wing = RustWing::with_cluster_checked(
            RustWingConfig::default()
                .with_cluster_enabled(true)
                .with_maintenance_enabled(false),
            Some(Cluster::new(
                UnavailablePresence {
                    fail_lease: Arc::new(AtomicBool::new(false)),
                    queries: Arc::new(AtomicUsize::new(0)),
                },
                NoopPublisher,
            )),
        )
        .await
        .unwrap();
        let handler = CountingHandler::default();
        let messages = [
            super::Message::Text("business".into()),
            super::Message::Binary(vec![1, 2, 3].into()),
            super::Message::Text(r#"{"type":"heartbeat","client_time":42}"#.into()),
        ];
        for message in messages {
            let mut accepted = wing.accept_user("alice").await.unwrap();
            let mut events = wing.subscribe_session_events();
            let handled = crate::websocket::handle_inbound_message(
                super::AxumMessageContext {
                    wing: wing.clone(),
                    session: accepted.session.clone(),
                },
                &handler,
                message,
            )
            .await
            .unwrap();
            assert!(handled);
            assert!(accepted.session.is_closed());
            assert_eq!(wing.connection_count().unwrap(), 0);
            assert_eq!(handler.0.load(Ordering::Relaxed), 0);
            assert!(matches!(
                events.try_recv().unwrap(),
                rust_wing_core::SessionEvent::Disconnected {
                    cause: rust_wing_core::DisconnectCause::Replaced,
                    ..
                }
            ));
            assert!(events.try_recv().is_err());
            assert_eq!(
                accepted.outbound.try_recv().unwrap().kind,
                super::FrameKind::Close
            );
            assert!(accepted.outbound.try_recv().is_err());
        }
        wing.shutdown().await.unwrap();
    }

    #[async_trait]
    impl PresenceStore for UnavailablePresence {
        async fn register(&self, _route: Route, _ttl: Duration) -> Result<()> {
            Ok(())
        }
        async fn claim(
            &self,
            _route: Route,
            _policy: ConnectionPolicy,
            _ttl: Duration,
        ) -> Result<RouteClaim> {
            Ok(RouteClaim::default())
        }
        async fn remove(
            &self,
            _system: &ConnectionType,
            _user: &UserId,
            _session: &SessionId,
        ) -> Result<()> {
            Ok(())
        }
        async fn touch(
            &self,
            _system: &ConnectionType,
            _user: &UserId,
            _session: &SessionId,
            _ttl: Duration,
        ) -> Result<RouteRefresh> {
            Ok(RouteRefresh::Lost)
        }
        async fn locate(&self, _system: &ConnectionType, _user: &UserId) -> Result<Vec<Route>> {
            Err(self.unavailable())
        }
        async fn locate_session(&self, _session: &SessionId) -> Result<Option<Route>> {
            Err(self.unavailable())
        }
        async fn list_routes(&self, _system: &ConnectionType) -> Result<Vec<Route>> {
            Err(self.unavailable())
        }
        async fn list_all_routes(&self) -> Result<Vec<Route>> {
            Err(self.unavailable())
        }
        async fn list_nodes(&self) -> Result<Vec<NodeId>> {
            Err(self.unavailable())
        }
        async fn register_node(
            &self,
            _node: &NodeId,
            _instance: &str,
            _ttl: Duration,
        ) -> Result<NodeLease> {
            if self.fail_lease.load(Ordering::Acquire) {
                Err(RustWingError::Cluster("lease refresh unavailable".into()))
            } else {
                Ok(NodeLease::Refreshed)
            }
        }
        async fn unregister_node(&self, _node: &NodeId, _instance: &str) -> Result<()> {
            Ok(())
        }
    }

    // A failing presence backend must not block local health or metric diagnostics 在线状态后端失败不能阻断本地健康和指标诊断
    #[tokio::test]
    async fn local_diagnostics_remain_available_during_lease_failure() {
        let fail_lease = Arc::new(AtomicBool::new(false));
        let queries = Arc::new(AtomicUsize::new(0));
        let wing = RustWing::with_cluster_checked(
            RustWingConfig::default()
                .with_cluster_enabled(true)
                .with_cluster_node_lease_ttl(Duration::from_millis(300))
                .with_maintenance_enabled(false),
            Some(Cluster::new(
                UnavailablePresence {
                    fail_lease: fail_lease.clone(),
                    queries: queries.clone(),
                },
                NoopPublisher,
            )),
        )
        .await
        .unwrap();
        let app = send_api_router_unprotected(wing.clone());
        fail_lease.store(true, Ordering::Release);
        tokio::time::timeout(Duration::from_secs(1), async {
            while wing.is_ready() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        let ready = app
            .clone()
            .oneshot(get_request("/health/ready"))
            .await
            .unwrap();
        assert_eq!(ready.status(), StatusCode::SERVICE_UNAVAILABLE);
        let health = response_json(ready).await;
        assert_eq!(health["node_lease_healthy"], false);
        assert_eq!(health["node_subscriber_ready"], true);
        assert!(
            health["last_error"]
                .as_str()
                .unwrap()
                .contains("lease refresh unavailable")
        );
        assert_eq!(
            app.clone()
                .oneshot(get_request("/health/live"))
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        let local = app
            .clone()
            .oneshot(get_request("/stats/local"))
            .await
            .unwrap();
        assert_eq!(local.status(), StatusCode::OK);
        let stats = response_json(local).await;
        assert_eq!(stats["active_transports"], 0);
        assert_eq!(stats["presence_cleanup_failures_total"], 0);
        let metrics = app.clone().oneshot(get_request("/metrics")).await.unwrap();
        assert_eq!(metrics.status(), StatusCode::OK);
        let metrics = axum::body::to_bytes(metrics.into_body(), 32 * 1024)
            .await
            .unwrap();
        let metrics = std::str::from_utf8(&metrics).unwrap();
        assert!(metrics.contains("rust_wing_node_lease_healthy 0\n"));
        assert!(metrics.contains("rust_wing_runtime_status{state=\"degraded\"} 1\n"));
        assert!(!metrics.contains("lease refresh unavailable"));
        assert_eq!(queries.load(Ordering::Acquire), 0);
        let detailed = app.clone().oneshot(get_request("/stats")).await.unwrap();
        assert_eq!(detailed.status(), StatusCode::GATEWAY_TIMEOUT);
        assert_eq!(queries.load(Ordering::Acquire), 1);
        fail_lease.store(false, Ordering::Release);
        tokio::time::timeout(Duration::from_secs(1), async {
            while !wing.is_ready() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        let ready = app.oneshot(get_request("/health/ready")).await.unwrap();
        assert_eq!(ready.status(), StatusCode::OK);
        assert_eq!(response_json(ready).await["node_lease_healthy"], true);
        assert_eq!(queries.load(Ordering::Acquire), 1);
        wing.shutdown().await.unwrap();
    }
}

// JSON gauges distinguish closing transports from active sessions and retain failure counters JSON 指标区分关闭中的传输与活跃会话，并保留失败计数
#[tokio::test]
async fn local_stats_reports_live_transport_and_backpressure_counters() {
    let wing = RustWing::new(
        RustWingConfig::default()
            .with_maintenance_enabled(false)
            .with_write_queue_capacity(1),
    );
    let accepted = wing.accept_user("alice").await.unwrap();
    let task = wing
        .spawn_session_transport(&accepted.session, std::future::pending())
        .unwrap();
    let app = send_api_router_unprotected(wing.clone());
    let stats = response_json(
        app.clone()
            .oneshot(get_request("/stats/local"))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(stats["active_transports"], 1);
    assert_eq!(stats["local_connections"], 1);
    wing.send_to_user("alice", OutboundFrame::text("one"))
        .await
        .unwrap();
    wing.send_to_user("alice", OutboundFrame::text("two"))
        .await
        .unwrap();
    let stats = response_json(
        app.clone()
            .oneshot(get_request("/stats/local"))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(stats["active_transports"], 1);
    assert_eq!(stats["local_connections"], 0);
    assert_eq!(stats["outbound_queue_full_disconnects_total"], 1);
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let stats = response_json(app.oneshot(get_request("/stats/local")).await.unwrap()).await;
    assert_eq!(stats["active_transports"], 0);
    assert_eq!(stats["outbound_queue_full_disconnects_total"], 1);
    wing.shutdown().await.unwrap();
}
