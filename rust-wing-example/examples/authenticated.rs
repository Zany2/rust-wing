use std::{error::Error, future::IntoFuture, time::Duration};

use async_trait::async_trait;
use axum::{
    Json, Router,
    extract::{State, ws::WebSocketUpgrade},
    http::{HeaderMap, StatusCode, Uri, header::AUTHORIZATION},
    response::{IntoResponse, Response},
    routing::get,
};
use rust_wing_axum::{
    ApiKeySendApiGuard, AxumAuthContext, AxumAuthError, AxumAuthPolicy, AxumAuthenticator,
    AxumMessageContext, AxumMessageHandler, AxumSendApiGuard, send_api_router,
    upgrade_with_auth_policy,
};
use rust_wing_core::{Identity, OutboundFrame, RustWing, RustWingConfig};
use serde_json::json;

type ExampleResult<T> = Result<T, Box<dyn Error + Send + Sync>>;
const AUTH_TIMEOUT: Duration = Duration::from_secs(3);

// Single-account demo verifier, not a login or token issuance system 单账号演示校验器，不是登录或令牌签发系统
#[derive(Clone)]
struct DemoTokenAuth(ApiKeySendApiGuard);

#[async_trait]
impl AxumAuthenticator for DemoTokenAuth {
    async fn authenticate(&self, context: AxumAuthContext) -> Result<Identity, AxumAuthError> {
        self.0
            .authorize(&context.headers)
            .await
            .map_err(|_| AxumAuthError::unauthorized("invalid credentials"))?;
        // Replace this with the identity returned by the application's verified login/session 生产接入替换为应用登录或会话校验返回的身份
        Ok(Identity::default_connection("reference-user").with_client("browser"))
    }
}

#[derive(Clone)]
struct AppState {
    wing: RustWing,
    auth: DemoTokenAuth,
    policy: AxumAuthPolicy,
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

async fn websocket(
    ws: WebSocketUpgrade,
    headers: HeaderMap,
    uri: Uri,
    State(state): State<AppState>,
) -> Response {
    upgrade_with_auth_policy(
        ws,
        state.wing,
        AxumAuthContext { headers, uri },
        state.auth,
        Echo,
        state.policy,
    )
    .await
}

// HTTP identity also comes from verified credentials, never a path/query user id HTTP 身份也来自校验后的凭据，不信任路径或查询中的用户标识
async fn me(
    State(state): State<AppState>,
    headers: HeaderMap,
    uri: Uri,
) -> Result<Response, Response> {
    let identity = tokio::time::timeout(
        AUTH_TIMEOUT,
        state.auth.authenticate(AxumAuthContext { headers, uri }),
    )
    .await
    .map_err(|_| {
        AxumAuthError {
            status: StatusCode::GATEWAY_TIMEOUT,
            message: "authentication timed out".into(),
        }
        .into_response()
    })?
    .map_err(IntoResponse::into_response)?;
    let sessions = state
        .wing
        .list_user_sessions_in(&identity.connection_type, &identity.user_id)
        .map_err(|_| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "session lookup unavailable",
            )
                .into_response()
        })?;
    Ok(Json(json!({"connection_type": identity.connection_type, "user_id": identity.user_id, "sessions": sessions})).into_response())
}

fn application(
    wing: RustWing,
    user_token: String,
    admin_key: String,
    origin: String,
) -> ExampleResult<Router> {
    for (name, key) in [("user token", &user_token), ("admin key", &admin_key)] {
        if key.len() < 32 || !key.bytes().all(|byte| byte.is_ascii_graphic()) {
            return Err(std::io::Error::other(format!(
                "{name} must contain at least 32 visible ASCII bytes"
            ))
            .into());
        }
    }
    if user_token == admin_key {
        return Err(std::io::Error::other("user token and admin key must differ").into());
    }
    let policy = AxumAuthPolicy::default()
        .with_timeout(AUTH_TIMEOUT)?
        .with_allowed_origins([origin])?;
    let auth = DemoTokenAuth(ApiKeySendApiGuard::with_header_name(
        format!("Bearer {user_token}"),
        AUTHORIZATION,
    ));
    let admin = send_api_router(wing.clone(), ApiKeySendApiGuard::new(admin_key));
    Ok(Router::new()
        .route("/health", get(|| async { Json(json!({"status":"up"})) }))
        .route("/me", get(me))
        .route("/ws", get(websocket))
        .with_state(AppState { wing, auth, policy })
        .nest("/internal", admin))
}

fn required(name: &str) -> ExampleResult<String> {
    std::env::var(name)
        .map_err(|_| std::io::Error::other(format!("set {name} to a valid Unicode value")).into())
}

#[tokio::main]
async fn main() -> ExampleResult<()> {
    let wing = RustWing::from_config(RustWingConfig::default()).await?;
    let app = application(
        wing.clone(),
        required("RUST_WING_REFERENCE_USER_TOKEN")?,
        required("RUST_WING_REFERENCE_ADMIN_KEY")?,
        required("RUST_WING_REFERENCE_ORIGIN")?,
    )?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:3001").await?;
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let mut server = tokio::spawn(
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .into_future(),
    );
    println!("authenticated reference listening on 127.0.0.1:3001; demo token verification only");
    tokio::select! {
        result = &mut server => {
            wing.shutdown().await?;
            result??;
            return Ok(());
        }
        signal = shutdown_signal() => {
            if let Err(error) = signal { eprintln!("shutdown signal failed: {error}"); }
        }
    }
    wing.start_draining();
    // Example propagation window; adjust to the deployment's readiness/removal timing 示例摘流传播窗口，按部署的就绪与移除时序调整
    tokio::time::sleep(Duration::from_secs(5)).await;
    let cleanup = wing.shutdown().await;
    let _ = stop.send(());
    let stopped = tokio::time::timeout(Duration::from_secs(5), &mut server).await;
    if stopped.is_err() {
        server.abort();
        let _ = (&mut server).await;
    }
    cleanup?;
    let stopped = stopped.map_err(|_| std::io::Error::other("HTTP shutdown timed out"))?;
    stopped??;
    Ok(())
}

async fn shutdown_signal() -> std::io::Result<()> {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! { result = tokio::signal::ctrl_c() => result, _ = terminate.recv() => Ok(()) }
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::{Body, to_bytes},
        http::{Method, Request},
    };
    use tower::ServiceExt;

    const USER: &str = "user-token-demo-only-00000000000001";
    const ADMIN: &str = "admin-key-demo-only-00000000000001";

    // A user can inspect only their own sessions, even when a query claims another user 用户查询声称其他用户时也只能查看自己的会话
    #[tokio::test]
    async fn user_identity_cannot_select_other_sessions_or_manage_them() {
        let wing = RustWing::new(RustWingConfig::default().with_maintenance_enabled(false));
        let _alice = wing.accept_user("reference-user").await.unwrap();
        let _other_system = wing
            .accept(Identity::new("admin", "reference-user"))
            .await
            .unwrap();
        let mut bob = wing.accept_user("bob").await.unwrap();
        let app = application(
            wing.clone(),
            USER.into(),
            ADMIN.into(),
            "https://app.example.test".into(),
        )
        .unwrap();
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/me?user_id=bob&connection_type=admin")
                    .header("authorization", format!("Bearer {USER}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), 4096).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["user_id"], "reference-user");
        assert_eq!(body["connection_type"], "default");
        assert_eq!(body["sessions"].as_array().unwrap().len(), 1);
        assert_eq!(body["sessions"][0]["user_id"], "reference-user");
        let request = |key: &str| {
            Request::builder()
                .method(Method::POST)
                .uri("/internal/send/user")
                .header("content-type", "application/json")
                .header("x-api-key", key)
                .body(Body::from(
                    r#"{"user_id":"bob","message":"admin delivery"}"#,
                ))
                .unwrap()
        };
        assert_eq!(
            app.clone().oneshot(request(USER)).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );
        assert!(bob.outbound.try_recv().is_err());
        assert_eq!(
            app.clone().oneshot(request(ADMIN)).await.unwrap().status(),
            StatusCode::OK
        );
        assert_eq!(bob.outbound.try_recv().unwrap().payload, b"admin delivery");
        assert_eq!(
            app.oneshot(Request::builder().uri("/me").body(Body::empty()).unwrap())
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED
        );
        wing.shutdown().await.unwrap();
    }

    // Credentials and allowed origins must be configured before opening the listener 监听前必须配置独立凭据和允许的 Origin
    #[tokio::test]
    async fn configuration_fails_closed() {
        let wing = RustWing::new(RustWingConfig::default().with_maintenance_enabled(false));
        for (user, admin, origin) in [
            ("", ADMIN, "https://app.example.test"),
            (USER, "", "https://app.example.test"),
            (USER, USER, "https://app.example.test"),
            (USER, ADMIN, "*"),
        ] {
            assert!(application(wing.clone(), user.into(), admin.into(), origin.into()).is_err());
        }
        wing.shutdown().await.unwrap();
    }
}
