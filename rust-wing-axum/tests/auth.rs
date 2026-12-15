use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use axum::{
    Router,
    extract::{State, ws::WebSocketUpgrade},
    http::{HeaderMap, StatusCode, Uri},
    response::Response,
    routing::get,
};
use futures_util::{SinkExt, StreamExt};
use rust_wing_axum::{
    AxumAuthContext, AxumAuthError, AxumAuthPolicy, AxumAuthenticator, AxumMessageContext,
    AxumMessageHandler, upgrade_with_auth_policy,
};
use rust_wing_core::{Identity, OutboundFrame, RustWing, RustWingConfig};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{Error, Message, client::IntoClientRequest},
};

const DEADLINE: Duration = Duration::from_secs(3);

#[derive(Clone)]
struct AppState {
    wing: RustWing,
    calls: Arc<AtomicUsize>,
    cancelled: Arc<AtomicUsize>,
}

struct Server {
    state: AppState,
    address: SocketAddr,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl Server {
    async fn start() -> Self {
        let state = AppState {
            wing: RustWing::new(RustWingConfig::default().with_maintenance_enabled(false)),
            calls: Arc::new(AtomicUsize::new(0)),
            cancelled: Arc::new(AtomicUsize::new(0)),
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let app = Router::new()
            .route("/ws", get(handler))
            .route("/native", get(handler))
            .route("/slow", get(handler))
            .route("/backend", get(handler))
            .with_state(state.clone());
        let task = tokio::spawn(async move { axum::serve(listener, app).await });
        Self {
            state,
            address,
            task,
        }
    }

    fn request(&self, path: &str, origins: &[&str], credential: &str) -> axum::http::Request<()> {
        let mut request = format!("ws://{}{path}", self.address)
            .into_client_request()
            .unwrap();
        request
            .headers_mut()
            .insert("authorization", credential.parse().unwrap());
        for origin in origins {
            request
                .headers_mut()
                .append("origin", origin.parse().unwrap());
        }
        request
    }

    async fn shutdown(mut self) {
        self.state.wing.shutdown().await.unwrap();
        self.task.abort();
        let _ = (&mut self.task).await;
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct Auth(AppState);
struct Cancelled(Arc<AtomicUsize>);
impl Drop for Cancelled {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

#[async_trait]
impl AxumAuthenticator for Auth {
    async fn authenticate(&self, context: AxumAuthContext) -> Result<Identity, AxumAuthError> {
        self.0.calls.fetch_add(1, Ordering::Relaxed);
        if context
            .headers
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            != Some("Bearer allowed")
        {
            return Err(AxumAuthError::unauthorized("invalid credentials"));
        }
        match context.uri.path() {
            "/slow" => {
                let _cancelled = Cancelled(self.0.cancelled.clone());
                std::future::pending().await
            }
            "/backend" => Err(AxumAuthError {
                status: StatusCode::SERVICE_UNAVAILABLE,
                message: "private-auth-backend-token".into(),
            }),
            _ => Ok(Identity::default_connection("verified-user").with_client("browser")),
        }
    }
}

struct Echo;
#[async_trait]
impl AxumMessageHandler for Echo {
    async fn handle_text(
        &self,
        context: AxumMessageContext,
        text: String,
    ) -> rust_wing_core::Result<()> {
        context.session.enqueue(OutboundFrame::text(text))
    }
}

async fn handler(
    ws: WebSocketUpgrade,
    headers: HeaderMap,
    uri: Uri,
    State(state): State<AppState>,
) -> Response {
    let policy = AxumAuthPolicy::default()
        .with_allowed_origins(["https://allowed.example"])
        .unwrap()
        .with_timeout(Duration::from_millis(50))
        .unwrap()
        .with_allow_missing_origin(uri.path() == "/native");
    upgrade_with_auth_policy(
        ws,
        state.wing.clone(),
        AxumAuthContext { headers, uri },
        Auth(state),
        Echo,
        policy,
    )
    .await
}

async fn reject(request: axum::http::Request<()>, expected: StatusCode) {
    let result = tokio::time::timeout(DEADLINE, connect_async(request))
        .await
        .unwrap();
    let Err(Error::Http(response)) = result else {
        panic!("expected HTTP rejection");
    };
    assert_eq!(response.status(), expected);
    let body = response.body().as_deref().unwrap_or_default();
    assert!(!String::from_utf8_lossy(body).contains("private-auth-backend-token"));
}

// Bad origins are rejected before authentication or local admission 非法 Origin 在认证和本地接入前被拒绝
#[tokio::test]
async fn origin_rejections_do_not_call_authentication() {
    let server = Server::start().await;
    let mut events = server.state.wing.subscribe_session_events();
    for origins in [
        vec![],
        vec!["null"],
        vec!["https://attacker.example"],
        vec!["https://allowed.example.attacker.example"],
        vec!["https://allowed.example/"],
        vec!["https://allowed.example, https://attacker.example"],
        vec!["https://allowed.example", "https://allowed.example"],
    ] {
        reject(
            server.request("/ws", &origins, "Bearer allowed"),
            StatusCode::FORBIDDEN,
        )
        .await;
    }
    reject(
        server.request("/native", &["https://attacker.example"], "Bearer allowed"),
        StatusCode::FORBIDDEN,
    )
    .await;
    assert_eq!(server.state.calls.load(Ordering::Relaxed), 0);
    assert_eq!(server.state.wing.connection_count().unwrap(), 0);
    assert!(events.try_recv().is_err());
    server.shutdown().await;
}

// A stalled authenticator is cancelled before upgrade and backend errors keep their status 认证挂起时在升级前取消，后端错误保留状态码
#[tokio::test]
async fn authentication_deadline_and_backend_failure_create_no_sessions() {
    let server = Server::start().await;
    let mut events = server.state.wing.subscribe_session_events();
    reject(
        server.request("/slow", &["https://allowed.example"], "Bearer allowed"),
        StatusCode::GATEWAY_TIMEOUT,
    )
    .await;
    assert_eq!(server.state.cancelled.load(Ordering::Relaxed), 1);
    reject(
        server.request("/backend", &["https://allowed.example"], "Bearer allowed"),
        StatusCode::SERVICE_UNAVAILABLE,
    )
    .await;
    server.state.wing.set_node_subscriber_ready(false);
    reject(
        server.request("/ws", &["https://allowed.example"], "Bearer invalid"),
        StatusCode::UNAUTHORIZED,
    )
    .await;
    reject(
        server.request("/ws", &["https://allowed.example"], "Bearer allowed"),
        StatusCode::SERVICE_UNAVAILABLE,
    )
    .await;
    assert_eq!(server.state.wing.connection_count().unwrap(), 0);
    assert!(events.try_recv().is_err());
    server.shutdown().await;
}

// Only the verified identity selects the session, even with forged query parameters 伪造查询参数也不能改变经过校验的会话身份
#[tokio::test]
async fn verified_identity_and_explicit_missing_origin_exception_work() {
    let server = Server::start().await;
    for (path, origins) in [
        (
            "/ws?user=attacker&connection_type=admin",
            vec!["https://allowed.example"],
        ),
        ("/native", vec![]),
    ] {
        let (mut socket, _) = tokio::time::timeout(
            DEADLINE,
            connect_async(server.request(path, &origins, "Bearer allowed")),
        )
        .await
        .unwrap()
        .unwrap();
        socket.send(Message::Text("hello".into())).await.unwrap();
        let message = tokio::time::timeout(DEADLINE, socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(message, Message::Text("hello".into()));
        assert_eq!(
            server
                .state
                .wing
                .list_user_sessions(&"verified-user".into())
                .unwrap()
                .len(),
            1
        );
        assert!(
            server
                .state
                .wing
                .list_user_sessions(&"attacker".into())
                .unwrap()
                .is_empty()
        );
        socket.close(None).await.unwrap();
        tokio::time::timeout(DEADLINE, async {
            while server.state.wing.connection_count().unwrap() != 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
    }
    server.shutdown().await;
}
