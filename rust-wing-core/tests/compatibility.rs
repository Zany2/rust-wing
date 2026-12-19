use rust_wing_core::{
    ClusterEnvelope, DisconnectCause, FrameKind, HEARTBEAT_EVENT, MessageType, OutboundFrame,
    RustWing, RustWingConfig, RustWingError, WsMessage, protocol::DEFAULT_PROTOCOL_VERSION,
};
use serde_json::{Value, json};

// Pin the wire format independently of our encoder 以独立样本约束线上格式
#[test]
fn v1_accepts_explicit_or_implicit_version_and_omits_unused_fields() {
    assert_eq!(DEFAULT_PROTOCOL_VERSION, 1);
    let minimal = json!({"type": "event", "event": "notice"});
    let implicit: WsMessage = serde_json::from_value(minimal.clone()).unwrap();
    let explicit: WsMessage = serde_json::from_value(json!({
        "version": 1, "type": "event", "event": "notice", "extension": true
    }))
    .unwrap();
    assert_eq!(implicit.version, 1);
    assert_eq!(implicit.message_type, MessageType::Event);
    assert_eq!(implicit, explicit);
    assert_eq!(serde_json::to_value(explicit).unwrap(), minimal);
}

#[tokio::test]
async fn heartbeat_ack_preserves_correlation_and_prefers_nested_time() {
    assert_eq!(HEARTBEAT_EVENT, "client_report");
    let wing = RustWing::from_config(RustWingConfig::default())
        .await
        .unwrap();
    let mut accepted = wing.accept_user("alice").await.unwrap();
    let input = json!({
        "type": "event", "event": "client_report",
        "request_id": "r1", "trace_id": "t1", "seq": 42,
        "client_time": 100, "data": {"client_time": 200}
    });
    let handled = wing
        .try_handle_heartbeat_text(&accepted.session, &input.to_string())
        .await
        .unwrap();
    assert!(handled);
    let frame = accepted.outbound.try_recv().unwrap();
    assert_eq!(frame.kind, FrameKind::Text);
    let ack: Value = serde_json::from_slice(&frame.payload).unwrap();
    assert!(ack.get("version").is_none());
    assert_eq!(ack["type"], "heartbeat_ack");
    assert_eq!(ack["event"], "client_report");
    for field in ["request_id", "trace_id", "seq", "client_time"] {
        assert_eq!(ack[field], input[field]);
    }
    assert_eq!(ack["data"]["client_heartbeat_time"], 200);
    assert_eq!(accepted.session.snapshot().client_heartbeat_time, 200);
    wing.shutdown().await.unwrap();
}

#[tokio::test]
async fn unsupported_heartbeat_is_rejected_but_business_versions_pass_through() {
    let wing = RustWing::from_config(RustWingConfig::default())
        .await
        .unwrap();
    let mut accepted = wing.accept_user("alice").await.unwrap();
    let before = accepted.session.snapshot();
    let result = wing
        .try_handle_heartbeat_text(
            &accepted.session,
            r#"{"type":"heartbeat","version":2,"client_time":123}"#,
        )
        .await;
    assert!(matches!(
        result,
        Err(RustWingError::UnsupportedProtocolVersion(2))
    ));
    let event = r#"{"type":"event","event":"notice","version":2}"#;
    let handled = wing
        .try_handle_heartbeat_text(&accepted.session, event)
        .await
        .unwrap();
    assert!(!handled);
    let after = accepted.session.snapshot();
    assert_eq!(after.client_heartbeat_time, before.client_heartbeat_time);
    assert_eq!(after.last_heartbeat_time, before.last_heartbeat_time);
    assert!(matches!(
        accepted.outbound.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
    wing.shutdown().await.unwrap();
}

#[test]
fn cluster_envelopes_preserve_legacy_sessions_and_typed_targets() {
    let cases = [
        (
            ClusterEnvelope::new_for_session("s1".into(), OutboundFrame::text("A")),
            json!({"target": {"Session": {"session_id": "s1"}}, "frame_kind": "text", "payload": [65]}),
        ),
        (
            ClusterEnvelope::new_for_session("s1".into(), OutboundFrame::close(""))
                .with_disconnect_cause(DisconnectCause::Replaced),
            json!({
                "target": {"Session": {"session_id": "s1"}}, "frame_kind": "close",
                "payload": [], "disconnect_cause": {"type": "replaced"}
            }),
        ),
        (
            ClusterEnvelope::new_for_rooms(
                "game".into(),
                vec!["team".into()],
                Some("s1".into()),
                OutboundFrame::binary([0, 255]),
            ),
            json!({
                "target": {"Rooms": {"connection_type": "game", "rooms": ["team"], "excluded": "s1"}},
                "frame_kind": "binary", "payload": [0, 255]
            }),
        ),
    ];
    for (envelope, wire) in cases {
        assert_eq!(serde_json::to_value(&envelope).unwrap(), wire);
        assert_eq!(
            serde_json::from_value::<ClusterEnvelope>(wire).unwrap(),
            envelope
        );
    }
}
