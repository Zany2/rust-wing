use std::time::Duration;

use rust_wing_core::{
    ConnectionPolicy, OutboundFrame, ResourceLimits, RustWing, RustWingConfig, RustWingError,
};
use tokio::task::JoinSet;

fn config() -> RustWingConfig {
    RustWingConfig::default()
        .with_maintenance_enabled(false)
        .with_default_connection_policy(ConnectionPolicy::MultiSession)
}

// Producer mistakes must be rejected without closing healthy recipients 发送方错误必须被拒绝，且不关闭健康接收方
#[tokio::test]
async fn protocol_invalid_frames_never_reach_recipients() {
    let wing = RustWing::from_config(config()).await.unwrap();
    let mut accepted = wing.accept_user("alice").await.unwrap();
    for frame in [
        OutboundFrame::text(vec![0xff]),
        OutboundFrame::ping(vec![0; 126]),
        OutboundFrame::pong(vec![0; 126]),
        OutboundFrame::close("x".repeat(124)),
        OutboundFrame::close(vec![0xff]),
    ] {
        assert!(wing.send_to_user("alice", frame.clone()).await.is_err());
        assert!(accepted.session.enqueue(frame).is_err());
        assert!(!accepted.session.is_closed());
        assert!(accepted.outbound.try_recv().is_err());
    }
    wing.shutdown().await.unwrap();
}

// Direct session and manager enqueues share a single counter 直接会话入队与管理器入队共用唯一计数
#[tokio::test]
async fn direct_and_managed_enqueues_are_counted_once() {
    let wing = RustWing::from_config(config()).await.unwrap();
    let accepted = wing.accept_user("alice").await.unwrap();
    accepted
        .session
        .enqueue(OutboundFrame::text("one"))
        .unwrap();
    wing.send_to_user("alice", OutboundFrame::text("two"))
        .await
        .unwrap();
    assert_eq!(
        wing.stats_snapshot()
            .unwrap()
            .outbound_frames_enqueued_total,
        2
    );
    wing.shutdown().await.unwrap();
}

// Wire limits count UTF-8 bytes, and binary payloads remain arbitrary 协议限制按 UTF-8 字节计量，二进制负载不受编码约束
#[test]
fn protocol_boundaries_accept_valid_control_payloads() {
    for frame in [
        OutboundFrame::ping(vec![0xff; 125]),
        OutboundFrame::pong(vec![0xff; 125]),
        OutboundFrame::close("中".repeat(41)),
        OutboundFrame::binary(vec![0xff]),
        OutboundFrame::text("中文"),
    ] {
        frame.validate().unwrap();
    }
    assert!(OutboundFrame::close("中".repeat(42)).validate().is_err());
}

// Rejected traffic and queue saturation are counted once at the session boundary 拒绝流量与队列饱和在会话边界精确计数
#[tokio::test]
async fn traffic_rejections_and_bytes_survive_session_removal() {
    let wing = RustWing::from_config(config().with_write_queue_capacity(1).with_resource_limits(
        ResourceLimits {
            max_message_bytes: 4,
            inbound_messages_per_second: 1,
            inbound_bytes_per_second: 4,
            ..ResourceLimits::default()
        },
    ))
    .await
    .unwrap();
    let accepted = wing.accept_user("alice").await.unwrap();
    accepted.session.check_inbound(4).unwrap();
    assert!(matches!(
        accepted.session.check_inbound(1),
        Err(RustWingError::RateLimited)
    ));
    assert!(matches!(
        accepted.session.check_inbound(5),
        Err(RustWingError::MessageTooLarge { .. })
    ));
    accepted
        .session
        .enqueue(OutboundFrame::text("one"))
        .unwrap();
    wing.send_to_user("alice", OutboundFrame::text("two"))
        .await
        .unwrap();
    assert!(accepted.session.is_closed());
    let stats = wing.stats_snapshot().unwrap();
    assert_eq!(stats.outbound_frames_enqueued_total, 1);
    assert_eq!(stats.outbound_bytes_enqueued_total, 3);
    assert_eq!(stats.outbound_frames_failed_total, 1);
    assert_eq!(stats.inbound_frames_accepted_total, 1);
    assert_eq!(stats.inbound_bytes_accepted_total, 4);
    assert_eq!(stats.inbound_frames_rejected_total, 2);
    assert_eq!(stats.inbound_rate_limited_total, 1);
    wing.shutdown().await.unwrap();
    assert_eq!(
        wing.stats_snapshot().unwrap().outbound_bytes_enqueued_total,
        3
    );
}

// The raw Tokio receiver remains compatible, while slots reserve worst-case payload bytes 保留原生 Tokio 接收器兼容性，槽位预留最坏负载字节数
#[tokio::test]
async fn queue_byte_budget_releases_slots_on_receive_and_drop() {
    let wing = RustWing::from_config(config().with_resource_limits(ResourceLimits {
        max_message_bytes: 4,
        max_queue_bytes: 8,
        ..ResourceLimits::default()
    }))
    .await
    .unwrap();
    let mut accepted = wing.accept_user("alice").await.unwrap();
    assert_eq!(accepted.outbound.max_capacity(), 2);
    accepted.session.enqueue(OutboundFrame::text("a")).unwrap();
    accepted
        .session
        .enqueue(OutboundFrame::text("bbbb"))
        .unwrap();
    assert!(matches!(
        accepted.session.enqueue(OutboundFrame::text("c")),
        Err(RustWingError::QueueFull)
    ));
    assert_eq!(accepted.outbound.recv().await.unwrap().payload, b"a");
    accepted
        .session
        .enqueue(OutboundFrame::text("cccc"))
        .unwrap();
    drop(accepted.outbound);
    assert!(matches!(
        accepted.session.enqueue(OutboundFrame::text("d")),
        Err(RustWingError::SessionClosed)
    ));
    wing.shutdown().await.unwrap();
}

// Invalid producer input must not disconnect a healthy recipient 非法发送负载不得断开健康接收方
#[tokio::test]
async fn oversized_messages_are_rejected_before_delivery() {
    let wing = RustWing::from_config(config().with_resource_limits(ResourceLimits {
        max_message_bytes: 4,
        ..ResourceLimits::default()
    }))
    .await
    .unwrap();
    let mut accepted = wing.accept_user("alice").await.unwrap();
    for result in [
        wing.send_to_user("alice", OutboundFrame::text("large"))
            .await,
        wing.broadcast_all(OutboundFrame::text("large")).await,
        wing.send_to_session(accepted.session.id(), OutboundFrame::text("large"))
            .await,
    ] {
        assert!(matches!(
            result,
            Err(RustWingError::MessageTooLarge { limit: 4 })
        ));
    }
    assert!(!accepted.session.is_closed());
    assert!(accepted.outbound.try_recv().is_err());
    accepted
        .session
        .enqueue(OutboundFrame::text("good"))
        .unwrap();
    assert_eq!(accepted.outbound.recv().await.unwrap().payload, b"good");
    wing.shutdown().await.unwrap();
}

// Capacity reservation is atomic across concurrent users; retained handles do not leak slots 并发用户原子预留容量，保留旧句柄不泄漏槽位
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_admissions_respect_connection_capacity() {
    let wing = RustWing::from_config(config().with_resource_limits(ResourceLimits {
        max_connections: 3,
        ..ResourceLimits::default()
    }))
    .await
    .unwrap();
    let mut tasks = JoinSet::new();
    for index in 0..32 {
        let wing = wing.clone();
        tasks.spawn(async move { wing.accept_user(format!("user-{index}")).await });
    }
    let mut accepted = Vec::new();
    while let Some(result) = tasks.join_next().await {
        match result.unwrap() {
            Ok(session) => accepted.push(session),
            Err(error) => assert!(matches!(
                error,
                RustWingError::CapacityExceeded("connections")
            )),
        }
    }
    assert_eq!(accepted.len(), 3);
    assert_eq!(wing.connection_count().unwrap(), 3);
    wing.unregister(&accepted[0].session).await.unwrap();
    let next = wing.accept_user("next").await.unwrap();
    assert!(!next.session.is_closed());
    assert_eq!(wing.connection_count().unwrap(), 3);
    wing.shutdown().await.unwrap();
}

// Independent token buckets reject count bursts and byte bursts independently 两种独立令牌分别限制消息数突发与字节突发
#[tokio::test]
async fn inbound_budgets_are_per_session_and_refill() {
    let wing = RustWing::from_config(config().with_resource_limits(ResourceLimits {
        max_message_bytes: 4,
        inbound_messages_per_second: 2,
        inbound_bytes_per_second: 4,
        ..ResourceLimits::default()
    }))
    .await
    .unwrap();
    let first = wing.accept_user("alice").await.unwrap();
    let second = wing.accept_user("bob").await.unwrap();
    first.session.check_inbound(4).unwrap();
    assert!(matches!(
        first.session.check_inbound(1),
        Err(RustWingError::RateLimited)
    ));
    second.session.check_inbound(0).unwrap();
    second.session.check_inbound(0).unwrap();
    assert!(matches!(
        second.session.check_inbound(0),
        Err(RustWingError::RateLimited)
    ));
    assert!(matches!(
        first.session.check_inbound(5),
        Err(RustWingError::MessageTooLarge { .. })
    ));
    tokio::time::sleep(Duration::from_millis(550)).await;
    first.session.check_inbound(2).unwrap();
    second.session.check_inbound(1).unwrap();
    wing.unregister(&first.session).await.unwrap();
    assert!(matches!(
        first.session.check_inbound(0),
        Err(RustWingError::SessionClosed)
    ));
    wing.shutdown().await.unwrap();
}

#[test]
fn invalid_resource_limits_are_rejected() {
    for limits in [
        ResourceLimits {
            max_connections: 0,
            ..ResourceLimits::default()
        },
        ResourceLimits {
            max_concurrent_admissions: usize::MAX,
            ..ResourceLimits::default()
        },
        ResourceLimits {
            max_message_bytes: 0,
            ..ResourceLimits::default()
        },
        ResourceLimits {
            max_queue_bytes: 1,
            ..ResourceLimits::default()
        },
        ResourceLimits {
            inbound_messages_per_second: 0,
            ..ResourceLimits::default()
        },
        ResourceLimits {
            inbound_bytes_per_second: 1,
            ..ResourceLimits::default()
        },
    ] {
        assert!(matches!(
            config().with_resource_limits(limits).validate(),
            Err(RustWingError::InvalidConfig(_))
        ));
    }
}

// Close notifications remain deliverable even with a full byte-limited queue 字节预算队列已满时仍可投递关闭通知
#[tokio::test]
async fn full_queue_close_reason_is_bounded_and_utf8() {
    let wing = RustWing::from_config(config().with_resource_limits(ResourceLimits {
        max_message_bytes: 128,
        max_queue_bytes: 128,
        ..ResourceLimits::default()
    }))
    .await
    .unwrap();
    let accepted = wing.accept_user("alice").await.unwrap();
    accepted
        .session
        .enqueue(OutboundFrame::binary(vec![0; 128]))
        .unwrap();
    let closed = accepted.session.subscribe_close();
    accepted.session.close("你好".repeat(100));
    let reason = closed.borrow().clone().unwrap();
    assert!(reason.len() <= 123);
    assert!(std::str::from_utf8(&reason).is_ok());
    wing.shutdown().await.unwrap();
}
