use std::collections::{HashMap, hash_map::Entry};
use std::time::Duration;

use rust_wing_core::protocol::DEFAULT_PROTOCOL_VERSION;
use rust_wing_core::{
    AcceptedSession, ClientId, ConnectionType, DeliveryReport, FrameKind, MessageId, MessageType,
    OutboundFrame, Result, RustWing, RustWingConfig, RustWingError, Session, UserId, WsMessage,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::time::{Instant, sleep_until};

#[path = "reliable_delivery/transport.rs"]
mod transport;

#[cfg(test)]
#[path = "reliable_delivery/tests.rs"]
mod tests;

// The same logical notice keeps its ID and payload across all attempts 同一通知的重试沿用原标识和内容
#[derive(Serialize, Deserialize)]
struct Notice {
    message_id: MessageId,
    text: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Stage {
    Received,
    Processed,
}

#[derive(Serialize, Deserialize)]
struct Ack {
    message_id: MessageId,
    stage: Stage,
}

impl Ack {
    fn frame(message_id: &MessageId, stage: Stage) -> Result<OutboundFrame> {
        let mut message = WsMessage::event(
            "notice_ack",
            Self {
                message_id: message_id.clone(),
                stage,
            },
        )?;
        message.server_time = None;
        message.to_text_frame()
    }
}

fn event_data<T: DeserializeOwned>(frame: &OutboundFrame, event: &str) -> Result<T> {
    if frame.kind != FrameKind::Text {
        return Err(RustWingError::InvalidFrame("expected a text event"));
    }
    let message: WsMessage = serde_json::from_slice(&frame.payload)?;
    if message.version != DEFAULT_PROTOCOL_VERSION {
        return Err(RustWingError::UnsupportedProtocolVersion(message.version));
    }
    if message.message_type != MessageType::Event || message.event.as_deref() != Some(event) {
        return Err(RustWingError::InvalidFrame("unexpected event"));
    }
    let data = message
        .data
        .ok_or(RustWingError::InvalidFrame("missing event data"))?;
    Ok(serde_json::from_value(data)?)
}

// One sender record for this notice, indexed by stable device identity 发送端为这条通知按稳定设备身份记录确认进度
struct Delivery {
    id: MessageId,
    frame: OutboundFrame,
    system: ConnectionType,
    user: UserId,
    recipients: HashMap<ClientId, Option<Stage>>,
}

impl Delivery {
    fn new(
        notice: Notice,
        system: ConnectionType,
        user: UserId,
        devices: impl IntoIterator<Item = ClientId>,
    ) -> Result<Self> {
        let frame = WsMessage::event("notice", &notice)?.to_text_frame()?;
        Ok(Self {
            id: notice.message_id,
            frame,
            system,
            user,
            recipients: devices.into_iter().map(|client| (client, None)).collect(),
        })
    }

    // Only trust the identity of the authenticated connection 只采用已认证连接的身份
    fn acknowledge(&mut self, session: &Session, frame: &OutboundFrame) -> Result<()> {
        let ack: Ack = event_data(frame, "notice_ack")?;
        if session.is_closed()
            || session.connection_type() != &self.system
            || session.user_id() != &self.user
            || ack.message_id != self.id
        {
            return Ok(());
        }
        if let Some(client) = session.client_id()
            && let Some(stage) = self.recipients.get_mut(client)
            && *stage != Some(Stage::Processed)
            && *stage != Some(ack.stage)
        {
            // A late receipt cannot undo completion 迟到的接收确认不能撤销处理完成状态
            *stage = Some(ack.stage);
            println!("ACK from {client} for {}: {:?}", self.id, ack.stage);
        }
        Ok(())
    }

    fn pending(&self) -> impl Iterator<Item = &ClientId> {
        self.recipients
            .iter()
            .filter_map(|(id, stage)| (*stage != Some(Stage::Processed)).then_some(id))
    }

    // Resolve current sessions for each unconfirmed device on every retry 每次重试按未确认的设备重新查找当前会话
    async fn retry_pending(&self, wing: &RustWing) -> Result<()> {
        for client in self.pending() {
            println!("Retrying {} for {client}", self.id);
            let result = wing
                .send_to_client_in(
                    self.system.clone(),
                    self.user.clone(),
                    Some(client.clone()),
                    self.frame.clone(),
                )
                .await;
            record_attempt(result)?;
        }
        Ok(())
    }
}

// Routing progress never clears a pending device 路由结果不会直接清除待确认设备
fn record_attempt(result: Result<DeliveryReport>) -> Result<()> {
    match result {
        Ok(report) => println!(
            "Queued {}, published {}, failed publishes {}",
            report.local_sessions, report.remote_nodes, report.remote_failures
        ),
        Err(error) => {
            let cause = match &error {
                RustWingError::PartialDelivery { report, source } => {
                    eprintln!(
                        "Queued {} before routing failed: {source}",
                        report.local_sessions
                    );
                    source.as_ref()
                }
                other => other,
            };
            if !matches!(cause, RustWingError::Timeout(_) | RustWingError::Cluster(_)) {
                return Err(error);
            }
            eprintln!("Unconfirmed attempt: {error}");
        }
    }
    Ok(())
}

// One device's inbox survives socket replacement. Inserting the notice is the business operation 每台设备的收件箱跨连接保留，插入通知即业务操作
#[derive(Default)]
struct Inbox(HashMap<MessageId, String>);

impl Inbox {
    fn receive(
        &mut self,
        session: &Session,
        frame: OutboundFrame,
        delivery: &mut Delivery,
        lose_final_ack: bool,
    ) -> Result<()> {
        let notice: Notice = event_data(&frame, "notice")?;
        delivery.acknowledge(session, &Ack::frame(&notice.message_id, Stage::Received)?)?;
        match self.0.entry(notice.message_id.clone()) {
            Entry::Vacant(entry) => {
                entry.insert(notice.text);
                println!("Stored {} on {:?}", notice.message_id, session.client_id());
            }
            Entry::Occupied(entry) if entry.get() == &notice.text => {
                println!("Duplicate {}, acknowledging again", notice.message_id);
            }
            _ => {
                return Err(RustWingError::InvalidFrame(
                    "message ID reused for different content",
                ));
            }
        }
        if !lose_final_ack {
            delivery.acknowledge(session, &Ack::frame(&notice.message_id, Stage::Processed)?)?;
        }
        Ok(())
    }
}

// Demo identities only. A real reconnect requires authentication and authorization 演示身份仅供本例使用，真实重连需要重新认证和授权
async fn demonstrate(wing: &RustWing, tablet: &mut AcceptedSession) -> Result<()> {
    let mut phone = wing.accept_client("alice", "phone").await?;
    let mut phone_inbox = Inbox::default();
    let mut tablet_inbox = Inbox::default();
    let mut delivery = Delivery::new(
        Notice {
            message_id: MessageId::generate(),
            text: "Release ready".into(),
        },
        ConnectionType::default(),
        "alice".into(),
        ["phone".into(), "tablet".into()],
    )?;

    // Local enqueue succeeds, remote publish fails, and the phone's final ACK is lost 本地入队成功，远端发布失败，手机处理完成的确认丢失
    record_attempt(
        wing.send_to_user_in(
            delivery.system.clone(),
            delivery.user.clone(),
            delivery.frame.clone(),
        )
        .await,
    )?;
    let mut drop_ack = true;
    // One initial send and at most two selective retries 首次投递后最多定向补发两轮
    for (round, wait_ms) in [100, 200, 400].into_iter().enumerate() {
        if round > 0 {
            delivery.retry_pending(wing).await?;
            // The phone reconnects after missing the first retry 手机错过首次补发后重新接入
            if phone.session.is_closed() {
                phone = wing.accept_client("alice", "phone").await?;
            }
        }
        // Incoming receipts cannot extend the deadline indefinitely 收到确认不延长本轮截止时间
        let deadline = Instant::now() + Duration::from_millis(wait_ms);
        while delivery.pending().next().is_some() {
            tokio::select! {
                Some(frame) = phone.outbound.recv(), if !phone.session.is_closed() => {
                    phone_inbox.receive(&phone.session, frame, &mut delivery, drop_ack)?;
                    if drop_ack {
                        drop_ack = false;
                        wing.unregister(&phone.session).await?;
                    }
                }
                Some(frame) = tablet.outbound.recv(), if !tablet.session.is_closed() => {
                    tablet_inbox.receive(&tablet.session, frame, &mut delivery, false)?;
                }
                _ = sleep_until(deadline) => break,
            }
        }
        if delivery.pending().next().is_none() {
            break;
        }
    }
    if delivery.pending().next().is_some() {
        eprintln!(
            "Unconfirmed devices: {:?}",
            delivery.pending().collect::<Vec<_>>()
        );
        return Err(RustWingError::Timeout("notice processing acknowledgement"));
    }
    println!(
        "Processed on both devices. Inbox sizes: phone {}, tablet {}",
        phone_inbox.0.len(),
        tablet_inbox.0.len()
    );
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let peer = RustWing::from_config(RustWingConfig::default()).await?;
    let result = async {
        let mut tablet = peer.accept_client("alice", "tablet").await?;
        let wing = transport::sender(&peer, &tablet.session).await?;
        let result = demonstrate(&wing, &mut tablet).await;
        wing.shutdown().await?;
        result
    }
    .await;
    peer.shutdown().await?;
    result
}
