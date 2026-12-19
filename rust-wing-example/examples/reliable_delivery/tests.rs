use super::*;
use rust_wing_core::Identity;

fn delivery() -> Result<Delivery> {
    Delivery::new(
        Notice {
            message_id: MessageId::generate(),
            text: "Release ready".into(),
        },
        ConnectionType::default(),
        "alice".into(),
        ["phone".into(), "phone".into()],
    )
}

#[tokio::test]
async fn first_publish_fails_and_only_the_tablet_needs_a_remote_retry() -> Result<()> {
    let peer = RustWing::from_config(RustWingConfig::default()).await?;
    let mut tablet = peer.accept_client("alice", "tablet").await?;
    let wing = transport::sender(&peer, &tablet.session).await?;
    demonstrate(&wing, &mut tablet).await?;
    let stats = wing.stats_snapshot()?;
    assert_eq!(stats.cluster_publishes_failed_total, 1);
    assert_eq!(stats.cluster_publishes_success_total, 1);
    assert!(tablet.outbound.is_empty());
    wing.shutdown().await?;
    peer.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn ack_requires_the_right_device_and_message_and_never_regresses() -> Result<()> {
    let wing = RustWing::from_config(RustWingConfig::default()).await?;
    let mut pending = delivery()?;
    let phone = wing.accept_client("alice", "phone").await?;
    let done = Ack::frame(&pending.id, Stage::Processed)?;
    for identity in [
        Identity::new("other", "alice").with_client("phone"),
        Identity::default_connection("bob").with_client("phone"),
        Identity::default_connection("alice").with_client("tablet"),
        Identity::default_connection("alice"),
    ] {
        let other = wing.accept(identity).await?;
        pending.acknowledge(&other.session, &done)?;
    }
    pending.acknowledge(
        &phone.session,
        &Ack::frame(&MessageId::generate(), Stage::Processed)?,
    )?;
    assert!(
        pending
            .acknowledge(&phone.session, &pending.frame.clone())
            .is_err()
    );
    assert_eq!(pending.pending().count(), 1);
    let replacement = wing.accept_client("alice", "phone").await?;
    pending.acknowledge(&phone.session, &done)?;
    assert_eq!(pending.pending().count(), 1);
    pending.acknowledge(&replacement.session, &done)?;
    pending.acknowledge(
        &replacement.session,
        &Ack::frame(&pending.id, Stage::Received)?,
    )?;
    assert_eq!(pending.pending().count(), 0);
    wing.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn lost_ack_retries_the_same_frame_only_for_the_unconfirmed_device() -> Result<()> {
    let wing = RustWing::from_config(RustWingConfig::default()).await?;
    let mut phone = wing.accept_client("alice", "phone").await?;
    let mut tablet = wing.accept_client("alice", "tablet").await?;
    let mut pending = delivery()?;
    pending.recipients.insert("tablet".into(), None);
    let mut inbox = Inbox::default();
    wing.send_to_user("alice", pending.frame.clone()).await?;
    inbox.receive(
        &phone.session,
        phone.outbound.try_recv().unwrap(),
        &mut pending,
        true,
    )?;
    Inbox::default().receive(
        &tablet.session,
        tablet.outbound.try_recv().unwrap(),
        &mut pending,
        false,
    )?;
    assert_eq!(pending.pending().count(), 1);
    wing.unregister(&phone.session).await?;
    let mut next = wing.accept_client("alice", "phone").await?;
    pending.retry_pending(&wing).await?;
    assert!(tablet.outbound.is_empty());
    let retry = next.outbound.try_recv().unwrap();
    assert_eq!(retry, pending.frame);
    inbox.receive(&next.session, retry, &mut pending, false)?;
    assert_eq!(inbox.0.len(), 1);
    assert_eq!(pending.pending().count(), 0);
    let conflict = WsMessage::event(
        "notice",
        Notice {
            message_id: pending.id.clone(),
            text: "different".into(),
        },
    )?
    .to_text_frame()?;
    assert!(
        inbox
            .receive(&next.session, conflict, &mut pending, false)
            .is_err()
    );
    assert_eq!(inbox.0[&pending.id], "Release ready");
    wing.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn an_offline_tablet_exhausts_the_retry_budget() -> Result<()> {
    let wing = RustWing::from_config(RustWingConfig::default()).await?;
    let mut tablet = wing.accept_client("alice", "tablet").await?;
    wing.unregister(&tablet.session).await?;
    let result = demonstrate(&wing, &mut tablet).await;
    assert!(matches!(
        result,
        Err(RustWingError::Timeout("notice processing acknowledgement"))
    ));
    wing.shutdown().await?;
    Ok(())
}

#[test]
fn partial_progress_preserves_permanent_errors() {
    let partial = |source| {
        Err(RustWingError::PartialDelivery {
            report: DeliveryReport {
                local_sessions: 1,
                ..Default::default()
            },
            source: Box::new(source),
        })
    };
    assert!(record_attempt(partial(RustWingError::Timeout("lookup"))).is_ok());
    assert!(matches!(
        record_attempt(partial(RustWingError::InvalidFrame("bad payload"))),
        Err(RustWingError::PartialDelivery { .. })
    ));
}
