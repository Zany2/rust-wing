use rust_wing_core::{Identity, OutboundFrame, Result, RustWing, RustWingConfig};

// Local demo identities only. Authorize room access in the application 仅使用本地演示身份，实际房间访问权限由应用校验
#[tokio::main]
async fn main() -> Result<()> {
    let wing = RustWing::from_config(RustWingConfig::default()).await?;
    let mut phone = wing.accept_client("alice", "phone").await?;
    let mut laptop = wing.accept_client("alice", "laptop").await?;
    let mut bob = wing.accept_user("bob").await?;
    let mut game = wing.accept(Identity::new("game", "alice")).await?;

    // A channel and an exact topic share the same membership rules 频道与精确主题共用成员规则
    let channel = "channel:team";
    let topic = "topic:release";
    wing.join_room(&phone.session, channel)?;
    wing.join_room(&laptop.session, channel)?;
    wing.join_room(&laptop.session, topic)?;
    wing.join_room(&bob.session, topic)?;
    wing.join_room(&game.session, channel)?;
    let joined_again = wing.join_room(&phone.session, channel)?;
    println!("Repeated join changed membership: {joined_again}");
    println!("Team members: {}", wing.room_member_count(channel)?);
    println!(
        "Laptop rooms: {:?}",
        wing.list_session_rooms(&laptop.session)?
    );

    // Alice's laptop matches both rooms, but only the sending phone is excluded 笔记本同时属于两个房间，仅排除发送消息的手机
    let report = wing
        .send_to_rooms_except(
            [channel, topic],
            phone.session.id(),
            OutboundFrame::text("Release ready"),
        )
        .await?;
    println!("Local recipients: {}", report.local_sessions);
    println!("Laptop: {:?}", laptop.outbound.try_recv());
    println!("Bob: {:?}", bob.outbound.try_recv());
    println!(
        "Phone and game queues empty: {} / {}",
        phone.outbound.is_empty(),
        game.outbound.is_empty()
    );

    // The same room name in another connection system has independent members 其他连接体系中的同名房间独立投递
    wing.send_to_room_in("game", channel, OutboundFrame::text("Game update"))
        .await?;
    println!("Game: {:?}", game.outbound.try_recv());

    // Address a temporary audience without changing subscriptions 临时批量投递不改变订阅关系
    wing.send_to_local_users_in(
        "default",
        ["alice", "alice"],
        OutboundFrame::text("Account update"),
    )
    .await?;
    println!(
        "Alice's devices: {:?} / {:?}",
        phone.outbound.try_recv(),
        laptop.outbound.try_recv()
    );
    let recipients = [phone.session.id().clone(), bob.session.id().clone()];
    wing.send_to_local_sessions_in("default", &recipients, OutboundFrame::text("Invitation"))
        .await?;
    println!(
        "Invitations: {:?} / {:?}",
        phone.outbound.try_recv(),
        bob.outbound.try_recv()
    );

    // Unregistering the final subscriber also removes the topic 最后一位订阅者注销时自动清理主题
    wing.leave_room(&laptop.session, topic)?;
    wing.unregister(&bob.session).await?;
    println!("Remaining default rooms: {:?}", wing.list_rooms()?);
    wing.shutdown().await?;
    Ok(())
}
