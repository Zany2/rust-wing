use std::convert::Infallible;
use std::sync::Arc;

use rust_wing_core::{Identity, OutboundFrame, RustWing, RustWingError, UserId};
use serde::Deserialize;
use serde_json::json;
use subtle::ConstantTimeEq;
use warp::http::{HeaderMap, StatusCode};
use warp::reply::Response;
use warp::{Filter, Rejection, Reply};

use super::socket;

const ORIGIN: &str = "http://127.0.0.1:3002";

// Demo only. Production identity must come from the application's verifier 仅供演示，生产身份应由应用鉴权服务提供
pub(super) struct DemoKeys {
    bearer: String,
    admin: String,
}

impl DemoKeys {
    pub(super) fn new(token: String, admin: String) -> std::io::Result<Self> {
        if token == admin
            || [&token, &admin]
                .iter()
                .any(|key| key.len() < 32 || !key.bytes().all(|b| b.is_ascii_graphic()))
        {
            return Err(std::io::Error::other(
                "use two distinct demo keys of at least 32 visible ASCII bytes",
            ));
        }
        Ok(Self {
            bearer: format!("Bearer {token}"),
            admin,
        })
    }
}

#[derive(Debug)]
struct Denied(StatusCode);
impl warp::reject::Reject for Denied {}

// Require exactly one matching value. Never take credentials from the URL 仅接受单个匹配的请求头，不从 URL 读取凭据
fn matches_header(headers: &HeaderMap, name: &str, expected: &str) -> bool {
    let mut values = headers.get_all(name).iter();
    values
        .next()
        .is_some_and(|value| bool::from(value.as_bytes().ct_eq(expected.as_bytes())))
        && values.next().is_none()
}

pub(super) fn application(
    wing: RustWing,
    keys: DemoKeys,
) -> impl Filter<Extract = (impl Reply,), Error = Rejection> + Clone {
    let keys = Arc::new(keys);
    let user_keys = keys.clone();
    let user = warp::header::headers_cloned().and_then(move |headers: HeaderMap| {
        let valid = matches_header(&headers, "authorization", &user_keys.bearer);
        async move {
            if !valid {
                return Err(warp::reject::custom(Denied(StatusCode::UNAUTHORIZED)));
            }
            Ok(Identity::default_connection("alice"))
        }
    });
    let admin = warp::header::headers_cloned()
        .and_then(move |headers: HeaderMap| {
            let valid = matches_header(&headers, "x-api-key", &keys.admin);
            async move {
                if !valid {
                    return Err(warp::reject::custom(Denied(StatusCode::FORBIDDEN)));
                }
                Ok(())
            }
        })
        .untuple_one();
    let state = warp::any().map(move || wing.clone());
    let ready = warp::path!("health" / "ready")
        .and(warp::get())
        .and(state.clone())
        .map(|wing: RustWing| {
            let runtime = wing.runtime_status();
            let status = if runtime == rust_wing_core::RuntimeStatus::Running {
                StatusCode::OK
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            };
            warp::reply::with_status(warp::reply::json(&json!({"status": runtime})), status)
        });
    let me = warp::path!("me")
        .and(warp::get())
        .and(user.clone())
        .and(state.clone())
        .map(|id: Identity, wing: RustWing| {
            match wing.list_user_sessions_in(&id.connection_type, &id.user_id) {
                Ok(sessions) => {
                    warp::reply::json(&json!({"user_id": id.user_id, "sessions": sessions}))
                        .into_response()
                }
                Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
            }
        });

    let ws = warp::path!("ws")
        .and(user)
        .and(warp::header::headers_cloned())
        .and(state.clone())
        .and(warp::ws())
        .map(
            |id: Identity, headers: HeaderMap, wing: RustWing, ws: warp::ws::Ws| {
                if !matches_header(&headers, "origin", ORIGIN) {
                    return StatusCode::FORBIDDEN.into_response();
                }
                if !wing.is_ready() {
                    return StatusCode::SERVICE_UNAVAILABLE.into_response();
                }
                let limit = wing.config().limits.max_message_bytes;
                ws.max_message_size(limit)
                    .max_frame_size(limit)
                    .on_upgrade(move |ws| socket::accept(ws, wing, id))
                    .into_response()
            },
        );

    // Authorize before reading a bounded JSON body 先鉴权，再读取有大小限制的 JSON 请求体
    let push = warp::path!("internal" / "push")
        .and(warp::post())
        .and(admin)
        .and(warp::body::content_length_limit(64 * 1024))
        .and(warp::body::json())
        .and(state)
        .and_then(push);
    ready
        .or(me)
        .or(ws)
        .or(push)
        .recover(|error: Rejection| async move {
            match error.find::<Denied>() {
                Some(denied) => Ok(denied.0.into_response()),
                None => Err(error),
            }
        })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Push {
    user_id: UserId,
    text: String,
}

async fn push(body: Push, wing: RustWing) -> Result<Response, Infallible> {
    if body.user_id.as_str().trim().is_empty() {
        return Ok(StatusCode::BAD_REQUEST.into_response());
    }
    let result = wing
        .send_to_user(body.user_id, OutboundFrame::text(body.text))
        .await;
    Ok(match result {
        Ok(report) => warp::reply::json(&json!({
            "local_sessions": report.local_sessions,
            "remote_nodes": report.remote_nodes,
            "remote_failures": report.remote_failures,
        }))
        .into_response(),
        Err(RustWingError::MessageTooLarge { .. }) => StatusCode::PAYLOAD_TOO_LARGE.into_response(),
        Err(RustWingError::RuntimeNotReady(_) | RustWingError::Timeout(_)) => {
            StatusCode::SERVICE_UNAVAILABLE.into_response()
        }
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    })
}
