use std::time::Duration;

use rust_wing_adapter::{RedisPresenceConfig, RedisPublisherConfig, redis_rust_wing_from_parts};
use rust_wing_core::{NodeId, OutboundFrame, RustWing, RustWingConfig};
use tokio::time::timeout;

type DemoResult = Result<(), Box<dyn std::error::Error>>;

#[tokio::main]
async fn main() -> DemoResult {
    let url = std::env::var("RUST_WING_REDIS_URL")?;
    // Use a fresh namespace and two independently generated node IDs 每次演示使用独立命名空间和两个不同的节点标识
    let prefix = format!("room-demo-{}", NodeId::generate());
    let presence = RedisPresenceConfig::new(&url).with_key_prefix(&prefix);
    let publisher = RedisPublisherConfig::new(&url).with_channel_prefix(prefix);
    let first = redis_rust_wing_from_parts(
        RustWingConfig::default(),
        presence.clone(),
        publisher.clone(),
    )
    .await?;
    let result = async {
        let second =
            redis_rust_wing_from_parts(RustWingConfig::default(), presence, publisher).await?;
        let delivery = demonstrate(first.wing(), second.wing()).await;
        second.shutdown().await?;
        delivery
    }
    .await;
    first.shutdown().await?;
    result
}

// Demo identities only. Authenticate and authorize each join in production 身份仅用于演示，生产环境应认证并逐次授权入房
async fn demonstrate(first: &RustWing, second: &RustWing) -> DemoResult {
    let alice = first.accept_user("alice").await?;
    let mut bob = second.accept_client("bob", "phone").await?;
    first.join_room(&alice.session, "team")?;
    second.join_room(&bob.session, "team")?;
    second.join_room(&bob.session, "release")?;

    let report = first
        .send_to_cluster_rooms_except(
            ["team", "release"],
            alice.session.id(),
            OutboundFrame::text("Release ready"),
        )
        .await?;
    println!("Published to {} remote nodes", report.remote_nodes);
    let wait = Duration::from_secs(5);
    let received = timeout(wait, bob.outbound.recv())
        .await?
        .ok_or("Bob disconnected")?;
    println!("Bob matched both rooms and received {received:?}");

    // UniqueClient replaces the old phone session across nodes 默认客户端唯一策略跨节点替换手机旧会话
    let mut closed = bob.session.subscribe_close();
    let mut moved = first.accept_client("bob", "phone").await?;
    timeout(wait, closed.changed()).await??;
    println!("Old node rooms: {:?}", second.list_rooms()?);
    println!(
        "New session before joining: {:?}",
        first.list_session_rooms(&moved.session)?
    );

    // Reauthorize access before subscribing the replacement 重新授权后再为新会话订阅
    first.join_room(&moved.session, "team")?;
    second
        .send_to_cluster_room("team", OutboundFrame::text("Welcome back"))
        .await?;
    let received = timeout(wait, moved.outbound.recv())
        .await?
        .ok_or("New session closed")?;
    println!("Bob on the first node: {received:?}");
    first.unregister(&moved.session).await?;
    first.leave_room(&alice.session, "team")?;
    println!("Remaining rooms: {:?}", first.list_rooms()?);
    Ok(())
}
