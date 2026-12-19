use super::*;
use rust_wing_core::{MessageType, RuntimeStatus, WsMessage};
use serde_json::{Value, json};
use warp::http::StatusCode;
use warp::test::{request, ws};

const USER: &str = "user-token-demo-only-00000000000001";
const ADMIN: &str = "admin-key-demo-only-00000000000001";
const ORIGIN: &str = "http://127.0.0.1:3002";

fn keys() -> routes::DemoKeys {
    routes::DemoKeys::new(USER.into(), ADMIN.into()).unwrap()
}

fn upgrade() -> warp::test::RequestBuilder {
    request()
        .path("/ws")
        .header("connection", "upgrade")
        .header("upgrade", "websocket")
        .header("sec-websocket-version", "13")
        .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==")
}

#[test]
fn demo_keys_must_be_distinct_and_nonempty() {
    assert!(routes::DemoKeys::new(String::new(), ADMIN.into()).is_err());
    assert!(routes::DemoKeys::new(USER.into(), USER.into()).is_err());
}

#[tokio::test]
async fn reject_unauthorized_requests_before_upgrade_or_body_parsing() {
    let wing = RustWing::from_config(RustWingConfig::default())
        .await
        .unwrap();
    let app = routes::application(wing.clone(), keys());
    let bearer = format!("Bearer {USER}");
    assert_eq!(
        upgrade()
            .header("origin", ORIGIN)
            .reply(&app)
            .await
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        upgrade()
            .header("authorization", &bearer)
            .header("origin", "https://other.example")
            .reply(&app)
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    let denied = request()
        .method("POST")
        .path("/internal/push")
        .header("x-api-key", USER)
        .body("invalid")
        .reply(&app)
        .await;
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);
    let large = request()
        .method("POST")
        .path("/internal/push")
        .header("x-api-key", ADMIN)
        .body(vec![0; 65537])
        .reply(&app)
        .await;
    assert_eq!(large.status(), StatusCode::PAYLOAD_TOO_LARGE);
    wing.start_draining();
    assert_eq!(
        upgrade()
            .header("authorization", &bearer)
            .header("origin", ORIGIN)
            .reply(&app)
            .await
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(wing.connection_count().unwrap(), 0);
    wing.shutdown().await.unwrap();
}

#[tokio::test]
async fn heartbeat_echo_targeted_push_and_shutdown_share_one_session() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let wing = RustWing::from_config(RustWingConfig::default())
            .await
            .unwrap();
        let app = routes::application(wing.clone(), keys());
        let bearer = format!("Bearer {USER}");
        let mut socket = ws()
            .path("/ws?user_id=bob")
            .header("host", "127.0.0.1")
            .header("authorization", &bearer)
            .header("origin", ORIGIN)
            .handshake(app.clone())
            .await
            .unwrap();
        // Wait for an application reply, not just HTTP 101 等待业务回包，确保升级后的接入已完成
        socket
            .send_text(r#"{"type":"heartbeat","request_id":"r1","data":{"client_time":42}}"#)
            .await;
        let ack: WsMessage =
            serde_json::from_slice(socket.recv().await.unwrap().as_bytes()).unwrap();
        assert_eq!(ack.message_type, MessageType::HeartbeatAck);
        assert_eq!(ack.request_id.as_deref(), Some("r1"));
        assert_eq!(ack.data.unwrap()["client_heartbeat_time"], 42);
        let me = request()
            .path("/me?user_id=bob")
            .header("authorization", &bearer)
            .reply(&app)
            .await;
        let me: Value = serde_json::from_slice(me.body()).unwrap();
        assert_eq!(me["user_id"], "alice");
        assert_eq!(me["sessions"].as_array().unwrap().len(), 1);
        assert_eq!(wing.stats_snapshot().unwrap().active_transports, 1);
        socket.send(warp::ws::Message::binary(vec![0, 255])).await;
        assert_eq!(socket.recv().await.unwrap().as_bytes(), &[0, 255]);

        wing.start_draining();
        assert_eq!(
            request().path("/health/ready").reply(&app).await.status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        for (user, expected) in [("bob", 0), ("alice", 1)] {
            let result = request()
                .method("POST")
                .path("/internal/push")
                .header("x-api-key", ADMIN)
                .json(&json!({"user_id":user,"text":user}))
                .reply(&app)
                .await;
            assert_eq!(result.status(), StatusCode::OK);
            let report: Value = serde_json::from_slice(result.body()).unwrap();
            assert_eq!(report["local_sessions"], expected);
        }
        assert_eq!(socket.recv().await.unwrap().to_str(), Ok("alice"));
        wing.shutdown().await.unwrap();
        socket.recv_closed().await.unwrap();
        assert_eq!(wing.runtime_status(), RuntimeStatus::Stopped);
        assert_eq!(wing.connection_count().unwrap(), 0);
        assert_eq!(wing.stats_snapshot().unwrap().active_transports, 0);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn replacement_closes_old_socket_and_client_close_removes_new_session() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let wing = RustWing::from_config(RustWingConfig::default())
            .await
            .unwrap();
        let app = routes::application(wing.clone(), keys());
        let connect = || {
            ws().path("/ws")
                .header("host", "127.0.0.1")
                .header("authorization", format!("Bearer {USER}"))
                .header("origin", ORIGIN)
                .handshake(app.clone())
        };
        let mut old = connect().await.unwrap();
        old.send_text("first").await;
        assert_eq!(old.recv().await.unwrap().to_str(), Ok("first"));
        let mut new = connect().await.unwrap();
        new.send_text("second").await;
        assert_eq!(new.recv().await.unwrap().to_str(), Ok("second"));
        old.recv_closed().await.unwrap();
        assert_eq!(wing.connection_count().unwrap(), 1);
        new.send(warp::ws::Message::close()).await;
        new.recv_closed().await.unwrap();
        while wing.stats_snapshot().unwrap().active_transports != 0 {
            tokio::task::yield_now().await;
        }
        assert_eq!(wing.connection_count().unwrap(), 0);
        wing.shutdown().await.unwrap();
    })
    .await
    .unwrap();
}
