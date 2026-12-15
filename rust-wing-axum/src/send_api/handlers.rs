use axum::Json;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use rust_wing_core::{ConnectionType, OutboundFrame, SessionId, UserId};

use crate::auth::AxumAuthError;

use super::types::{
    AxumSendApiState, BroadcastRequest, DisconnectClientRequest, DisconnectSessionRequest,
    DisconnectUserRequest, SendApiResponse, SendToClientRequest, SendToSessionRequest,
    SendToUserRequest,
};

pub(super) async fn send_to_user(
    State(state): State<AxumSendApiState>,
    headers: HeaderMap,
    Json(request): Json<SendToUserRequest>,
) -> std::result::Result<Json<SendApiResponse>, Response> {
    authorize_send_api(&state, &headers).await?;
    let connection_type = request.connection_type.map(ConnectionType::from);
    let frame = OutboundFrame::text(request.message);
    let user_id = UserId::from(request.user_id.as_str());
    let report = match connection_type {
        Some(connection_type) => {
            state
                .wing
                .send_to_user_in(connection_type, user_id, frame)
                .await
        }
        None => state.wing.send_to_user(user_id, frame).await,
    }
    .map_err(send_api_error)?;
    Ok(Json(send_response(report)))
}

pub(super) async fn send_to_client(
    State(state): State<AxumSendApiState>,
    headers: HeaderMap,
    Json(request): Json<SendToClientRequest>,
) -> std::result::Result<Json<SendApiResponse>, Response> {
    authorize_send_api(&state, &headers).await?;
    let connection_type = request.connection_type.map(ConnectionType::from);
    let frame = OutboundFrame::text(request.message);
    let user_id = UserId::from(request.user_id.as_str());
    let report = match connection_type {
        Some(connection_type) => {
            state
                .wing
                .send_to_client_in(connection_type, user_id, request.client_id, frame)
                .await
        }
        None => {
            state
                .wing
                .send_to_client(user_id, request.client_id, frame)
                .await
        }
    }
    .map_err(send_api_error)?;
    Ok(Json(send_response(report)))
}

pub(super) async fn send_to_session(
    State(state): State<AxumSendApiState>,
    headers: HeaderMap,
    Json(request): Json<SendToSessionRequest>,
) -> std::result::Result<Json<SendApiResponse>, Response> {
    authorize_send_api(&state, &headers).await?;
    let frame = OutboundFrame::text(request.message);
    let report = state
        .wing
        .send_to_session(&SessionId::from(request.session_id.as_str()), frame)
        .await
        .map_err(send_api_error)?;
    Ok(Json(send_response(report)))
}

pub(super) async fn broadcast(
    State(state): State<AxumSendApiState>,
    headers: HeaderMap,
    Json(request): Json<BroadcastRequest>,
) -> std::result::Result<Json<SendApiResponse>, Response> {
    authorize_send_api(&state, &headers).await?;
    let frame = OutboundFrame::text(request.message);
    let report = match request.connection_type {
        Some(connection_type) => {
            state
                .wing
                .broadcast_in(ConnectionType::from(connection_type), frame)
                .await
        }
        None => state.wing.broadcast(frame).await,
    }
    .map_err(send_api_error)?;
    Ok(Json(send_response(report)))
}

pub(super) async fn broadcast_all(
    State(state): State<AxumSendApiState>,
    headers: HeaderMap,
    Json(request): Json<BroadcastRequest>,
) -> std::result::Result<Json<SendApiResponse>, Response> {
    authorize_send_api(&state, &headers).await?;
    let frame = OutboundFrame::text(request.message);
    let report = state
        .wing
        .broadcast_all(frame)
        .await
        .map_err(send_api_error)?;
    Ok(Json(send_response(report)))
}

pub(super) async fn disconnect_user(
    State(state): State<AxumSendApiState>,
    headers: HeaderMap,
    Json(request): Json<DisconnectUserRequest>,
) -> std::result::Result<Json<SendApiResponse>, Response> {
    authorize_send_api(&state, &headers).await?;
    let connection_type = request.connection_type.map(ConnectionType::from);
    let report = match connection_type {
        Some(connection_type) => {
            state
                .wing
                .disconnect_user_in(
                    connection_type,
                    UserId::from(request.user_id.as_str()),
                    disconnect_reason(request.reason),
                )
                .await
        }
        None => {
            state
                .wing
                .disconnect_user(
                    UserId::from(request.user_id.as_str()),
                    disconnect_reason(request.reason),
                )
                .await
        }
    }
    .map_err(send_api_error)?;
    Ok(Json(send_response(report)))
}

pub(super) async fn disconnect_client(
    State(state): State<AxumSendApiState>,
    headers: HeaderMap,
    Json(request): Json<DisconnectClientRequest>,
) -> std::result::Result<Json<SendApiResponse>, Response> {
    authorize_send_api(&state, &headers).await?;
    let connection_type = request.connection_type.map(ConnectionType::from);
    let report = match connection_type {
        Some(connection_type) => {
            state
                .wing
                .disconnect_client_in(
                    connection_type,
                    UserId::from(request.user_id.as_str()),
                    request.client_id,
                    disconnect_reason(request.reason),
                )
                .await
        }
        None => {
            state
                .wing
                .disconnect_client(
                    UserId::from(request.user_id.as_str()),
                    request.client_id,
                    disconnect_reason(request.reason),
                )
                .await
        }
    }
    .map_err(send_api_error)?;
    Ok(Json(send_response(report)))
}

pub(super) async fn disconnect_session(
    State(state): State<AxumSendApiState>,
    headers: HeaderMap,
    Json(request): Json<DisconnectSessionRequest>,
) -> std::result::Result<Json<SendApiResponse>, Response> {
    authorize_send_api(&state, &headers).await?;
    let report = state
        .wing
        .disconnect_session(
            &SessionId::from(request.session_id.as_str()),
            disconnect_reason(request.reason),
        )
        .await
        .map_err(send_api_error)?;
    Ok(Json(send_response(report)))
}

// Local diagnostics remain available without consulting the presence backend 本地诊断无需访问在线状态后端
pub(super) async fn get_local_stats(
    State(state): State<AxumSendApiState>,
    headers: HeaderMap,
) -> std::result::Result<Json<rust_wing_core::StatsSnapshot>, Response> {
    authorize_send_api(&state, &headers).await?;
    state
        .wing
        .stats_snapshot()
        .map(Json)
        .map_err(send_api_error)
}

// Scrapes use only local state and retain authentication during dependency outages 采集仅使用本地状态，依赖故障期间仍保留认证保护
pub(super) async fn get_metrics(
    State(state): State<AxumSendApiState>,
    headers: HeaderMap,
) -> std::result::Result<impl IntoResponse, Response> {
    authorize_send_api(&state, &headers).await?;
    let stats = state.wing.stats_snapshot().map_err(send_api_error)?;
    let body = super::metrics::render(&stats, &state.wing.health());
    Ok((
        [(
            axum::http::header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        body,
    ))
}

// A responsive HTTP service is live independently of dependency readiness HTTP 服务可响应即表示存活，与依赖就绪状态独立
pub(super) async fn get_liveness(
    State(state): State<AxumSendApiState>,
    headers: HeaderMap,
) -> std::result::Result<Json<rust_wing_core::RuntimeHealth>, Response> {
    authorize_send_api(&state, &headers).await?;
    Ok(Json(state.wing.health()))
}

// Retain the JSON snapshot even when readiness returns 503 就绪返回 503 时仍保留 JSON 快照
pub(super) async fn get_readiness(
    State(state): State<AxumSendApiState>,
    headers: HeaderMap,
) -> std::result::Result<(StatusCode, Json<rust_wing_core::RuntimeHealth>), Response> {
    authorize_send_api(&state, &headers).await?;
    let health = state.wing.health();
    let status = if health.status == rust_wing_core::RuntimeStatus::Running {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    Ok((status, Json(health)))
}

pub(super) async fn get_stats(
    State(state): State<AxumSendApiState>,
    headers: HeaderMap,
) -> std::result::Result<Json<rust_wing_core::StatsSnapshot>, Response> {
    authorize_send_api(&state, &headers).await?;
    state
        .wing
        .detailed_stats_snapshot()
        .await
        .map(Json)
        .map_err(send_api_error)
}

pub(super) async fn get_cluster_nodes(
    State(state): State<AxumSendApiState>,
    headers: HeaderMap,
) -> std::result::Result<Json<Vec<rust_wing_core::NodeId>>, Response> {
    authorize_send_api(&state, &headers).await?;
    state
        .wing
        .list_cluster_nodes()
        .await
        .map(Json)
        .map_err(send_api_error)
}

pub(super) async fn get_cluster_routes(
    State(state): State<AxumSendApiState>,
    headers: HeaderMap,
) -> std::result::Result<Json<Vec<rust_wing_core::Route>>, Response> {
    authorize_send_api(&state, &headers).await?;
    state
        .wing
        .list_all_cluster_routes()
        .await
        .map(Json)
        .map_err(send_api_error)
}

pub(super) async fn get_system_cluster_routes(
    State(state): State<AxumSendApiState>,
    headers: HeaderMap,
    axum::extract::Path(connection_type): axum::extract::Path<String>,
) -> std::result::Result<Json<Vec<rust_wing_core::Route>>, Response> {
    authorize_send_api(&state, &headers).await?;
    state
        .wing
        .list_cluster_routes(&ConnectionType::from(connection_type))
        .await
        .map(Json)
        .map_err(send_api_error)
}

pub(super) async fn send_to_system_user(
    State(state): State<AxumSendApiState>,
    headers: HeaderMap,
    axum::extract::Path(connection_type): axum::extract::Path<String>,
    Json(mut request): Json<SendToUserRequest>,
) -> std::result::Result<Json<SendApiResponse>, Response> {
    request.connection_type = Some(connection_type);
    send_to_user(State(state), headers, Json(request)).await
}

// The system path selects the same client workflow with the existing guard 体系路径复用带有现有保护器的客户端投递流程
pub(super) async fn send_to_system_client(
    State(state): State<AxumSendApiState>,
    headers: HeaderMap,
    axum::extract::Path(connection_type): axum::extract::Path<String>,
    Json(mut request): Json<SendToClientRequest>,
) -> std::result::Result<Json<SendApiResponse>, Response> {
    request.connection_type = Some(connection_type);
    send_to_client(State(state), headers, Json(request)).await
}

pub(super) async fn send_to_system_broadcast(
    State(state): State<AxumSendApiState>,
    headers: HeaderMap,
    axum::extract::Path(connection_type): axum::extract::Path<String>,
    Json(mut request): Json<BroadcastRequest>,
) -> std::result::Result<Json<SendApiResponse>, Response> {
    authorize_send_api(&state, &headers).await?;
    request.connection_type = Some(connection_type);
    let connection_type = ConnectionType::from(request.connection_type.unwrap());
    let frame = OutboundFrame::text(request.message);
    let report = state
        .wing
        .broadcast_in(connection_type, frame)
        .await
        .map_err(send_api_error)?;
    Ok(Json(send_response(report)))
}

pub(super) async fn disconnect_system_user(
    State(state): State<AxumSendApiState>,
    headers: HeaderMap,
    axum::extract::Path(connection_type): axum::extract::Path<String>,
    Json(mut request): Json<DisconnectUserRequest>,
) -> std::result::Result<Json<SendApiResponse>, Response> {
    request.connection_type = Some(connection_type);
    disconnect_user(State(state), headers, Json(request)).await
}

pub(super) async fn disconnect_system_client(
    State(state): State<AxumSendApiState>,
    headers: HeaderMap,
    axum::extract::Path(connection_type): axum::extract::Path<String>,
    Json(mut request): Json<DisconnectClientRequest>,
) -> std::result::Result<Json<SendApiResponse>, Response> {
    request.connection_type = Some(connection_type);
    disconnect_client(State(state), headers, Json(request)).await
}

async fn authorize_send_api(
    state: &AxumSendApiState,
    headers: &HeaderMap,
) -> std::result::Result<(), Response> {
    tokio::time::timeout(
        crate::auth::DEFAULT_AUTH_TIMEOUT,
        state.guard.authorize(headers),
    )
    .await
    .map_err(|_| {
        AxumAuthError {
            status: StatusCode::GATEWAY_TIMEOUT,
            message: "authorization timed out".into(),
        }
        .into_response()
    })?
    .map_err(auth_error_response)?;
    Ok(())
}

fn disconnect_reason(reason: Option<String>) -> String {
    reason.unwrap_or_else(|| "disconnected".into())
}

fn send_response(report: rust_wing_core::DeliveryReport) -> SendApiResponse {
    SendApiResponse {
        delivered: report.delivered(),
        local_sessions: report.local_sessions,
        remote_nodes: report.remote_nodes,
        remote_failures: report.remote_failures,
    }
}

fn auth_error_response(error: AxumAuthError) -> Response {
    error.into_response()
}

fn send_api_error(error: rust_wing_core::RustWingError) -> Response {
    let status = send_api_error_status(&error);
    match error {
        rust_wing_core::RustWingError::PartialDelivery { report, source } => (
            status,
            Json(serde_json::json!({
                "error": "partial_delivery",
                "message": source.to_string(),
                "report": send_response(report),
            })),
        )
            .into_response(),
        error => (status, error.to_string()).into_response(),
    }
}

fn send_api_error_status(error: &rust_wing_core::RustWingError) -> StatusCode {
    // Preserve typed availability and timeout errors for API clients 为 API 调用方保留可用性与超时错误类型
    match error {
        rust_wing_core::RustWingError::PartialDelivery { source, .. } => {
            send_api_error_status(source)
        }
        rust_wing_core::RustWingError::InvalidFrame(_)
        | rust_wing_core::RustWingError::UnsupportedProtocolVersion(_) => StatusCode::BAD_REQUEST,
        rust_wing_core::RustWingError::MessageTooLarge { .. } => StatusCode::PAYLOAD_TOO_LARGE,
        rust_wing_core::RustWingError::RateLimited => StatusCode::TOO_MANY_REQUESTS,
        rust_wing_core::RustWingError::CapacityExceeded(_) => StatusCode::SERVICE_UNAVAILABLE,
        rust_wing_core::RustWingError::RuntimeNotReady(_)
        | rust_wing_core::RustWingError::BackendUnavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
        rust_wing_core::RustWingError::Timeout(_) => StatusCode::GATEWAY_TIMEOUT,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

#[cfg(test)]
mod tests {
    use super::send_api_error;
    use axum::{http::StatusCode, response::IntoResponse};
    use rust_wing_core::RustWingError;

    // Resource failures have actionable HTTP statuses 资源失败返回可处理的 HTTP 状态
    #[test]
    fn send_api_resource_errors_have_specific_http_statuses() {
        for (error, expected) in [
            (
                RustWingError::MessageTooLarge { limit: 64 },
                StatusCode::PAYLOAD_TOO_LARGE,
            ),
            (RustWingError::RateLimited, StatusCode::TOO_MANY_REQUESTS),
            (
                RustWingError::CapacityExceeded("connections"),
                StatusCode::SERVICE_UNAVAILABLE,
            ),
        ] {
            assert_eq!(send_api_error(error).status(), expected);
        }
    }

    // API callers must be able to distinguish unavailable dependencies from gateway timeouts API 调用方应能区分依赖不可用与网关超时
    #[test]
    fn send_api_dependency_errors_have_specific_http_statuses() {
        for (error, expected) in [
            (
                RustWingError::RuntimeNotReady("Stopping".into()),
                StatusCode::SERVICE_UNAVAILABLE,
            ),
            (
                RustWingError::BackendUnavailable("redis".into()),
                StatusCode::SERVICE_UNAVAILABLE,
            ),
            (
                RustWingError::Timeout("presence lookup"),
                StatusCode::GATEWAY_TIMEOUT,
            ),
        ] {
            let response = send_api_error(error).into_response();
            assert_eq!(response.status(), expected);
        }
    }

    // Unexpected backend failures retain their original 500 status and context 未知后端错误保留原有 500 状态与上下文
    #[tokio::test]
    async fn send_api_unexpected_errors_keep_internal_status() {
        let response = send_api_error(RustWingError::Cluster("backend failed".into()));
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            response.headers()["content-type"],
            "text/plain; charset=utf-8"
        );
        let body = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        assert!(
            std::str::from_utf8(&body)
                .unwrap()
                .contains("backend failed")
        );
    }

    // Partial results retain the original error status rather than becoming HTTP successes 部分结果保留原错误状态，不变为 HTTP 成功
    #[tokio::test]
    async fn send_api_partial_delivery_preserves_source_status() {
        for (source, status) in [
            (
                RustWingError::BackendUnavailable("redis".into()),
                StatusCode::SERVICE_UNAVAILABLE,
            ),
            (
                RustWingError::Timeout("presence lookup"),
                StatusCode::GATEWAY_TIMEOUT,
            ),
            (
                RustWingError::Cluster("lookup failed".into()),
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
        ] {
            let message = source.to_string();
            let response = send_api_error(RustWingError::PartialDelivery {
                report: rust_wing_core::DeliveryReport {
                    local_sessions: 2,
                    remote_nodes: 0,
                    remote_failures: 0,
                },
                source: Box::new(source),
            });
            assert_eq!(response.status(), status);
            assert_eq!(response.headers()["content-type"], "application/json");
            let body = axum::body::to_bytes(response.into_body(), 2048)
                .await
                .unwrap();
            let payload: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(payload["error"], "partial_delivery");
            assert_eq!(payload["message"], message);
            assert_eq!(payload["report"]["local_sessions"], 2);
            assert_eq!(payload["report"]["delivered"], 2);
        }
    }
}
