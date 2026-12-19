use std::collections::HashSet;

use tokio::task::JoinSet;

use crate::cluster::{ClusterEnvelope, ClusterTarget, Route};
use crate::error::{Result, RustWingError};
use crate::identity::{ClientId, ConnectionType, SessionId, UserId};
use crate::lifecycle::DisconnectCause;
use crate::protocol::{FrameKind, OutboundFrame};
use crate::session::Session;

use super::presence::presence_operation;
use super::registry::ClientRouteKey;
use super::{DeliveryReport, RustWing};

// Bound each backend publish so one stalled node cannot block the rest 限制单次后端发布，避免一个节点挂起阻塞其余节点
const CLUSTER_PUBLISH_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
// Bound fanout tasks per operation while letting healthy nodes progress 每次操作限制扇出任务数，同时允许健康节点继续推进
const CLUSTER_PUBLISH_CONCURRENCY: usize = 16;
// Bound cleanup work separately from successful local enqueues 单独限制清理工作，不阻塞成功的本地入队
const LOCAL_CLEANUP_CONCURRENCY: usize = 16;

impl RustWing {
    // Reject oversized payloads before cloning, routing, or changing any session 在复制、路由或变更会话前拒绝超大负载
    pub(super) fn validate_frame(&self, frame: &OutboundFrame) -> Result<()> {
        let limit = self.config().limits.effective_message_bytes();
        if frame.payload.len() > limit {
            return Err(RustWingError::MessageTooLarge { limit });
        }
        frame.validate()
    }
    // Send one frame to a default-system user locally or through the cluster 本地或经由集群向默认连接体系用户发送一帧
    pub async fn send_to_user(
        &self,
        user_id: impl Into<UserId>,
        frame: OutboundFrame,
    ) -> Result<DeliveryReport> {
        self.send_to_user_in(ConnectionType::default(), user_id, frame)
            .await
    }

    // Send one frame to a user in one connection system 向某个连接体系中的用户发送一帧
    pub async fn send_to_user_in(
        &self,
        connection_type: impl Into<ConnectionType>,
        user_id: impl Into<UserId>,
        frame: OutboundFrame,
    ) -> Result<DeliveryReport> {
        self.send_to_user_inner(connection_type, user_id, frame)
            .await
    }

    // Send one frame to a default-system user client slot locally or through the cluster 本地或经由集群向默认连接体系用户客户端槽位发送一帧
    pub async fn send_to_client<C>(
        &self,
        user_id: impl Into<UserId>,
        client_id: Option<C>,
        frame: OutboundFrame,
    ) -> Result<DeliveryReport>
    where
        C: Into<ClientId>,
    {
        self.send_to_client_in(ConnectionType::default(), user_id, client_id, frame)
            .await
    }

    // Send one frame to a user client slot in one connection system 向某个连接体系中的用户客户端槽位发送一帧
    pub async fn send_to_client_in<C>(
        &self,
        connection_type: impl Into<ConnectionType>,
        user_id: impl Into<UserId>,
        client_id: Option<C>,
        frame: OutboundFrame,
    ) -> Result<DeliveryReport>
    where
        C: Into<ClientId>,
    {
        let connection_type = connection_type.into();
        let user_id = user_id.into();
        let client_id = client_id.map(Into::into);
        self.validate_frame(&frame)?;
        if frame.kind == FrameKind::Close {
            return self
                .disconnect_client_in(connection_type, user_id, client_id, frame.payload)
                .await;
        }
        let client_key =
            ClientRouteKey::new(connection_type.clone(), user_id.clone(), client_id.clone());
        let sent = self
            .send_local_to_client_key_async(&client_key, frame.clone())
            .await?;

        let Some(cluster) = &self.inner.cluster else {
            return Ok(DeliveryReport {
                local_sessions: sent,
                remote_nodes: 0,
                remote_failures: 0,
            });
        };
        if !self.inner.config.cluster.enabled {
            return Ok(DeliveryReport {
                local_sessions: sent,
                remote_nodes: 0,
                remote_failures: 0,
            });
        }

        let routes = presence_operation(
            "presence user lookup",
            cluster.presence.locate(&connection_type, &user_id),
        )
        .await
        .map_err(|error| error.with_local_delivery(sent))?
        .into_iter()
        .filter(|route| route.client_id == client_id)
        .collect::<Vec<_>>();
        let (remote_nodes, remote_failures) = self
            .publish_grouped_remote_routes(
                routes,
                ClusterEnvelope::new_for_client(
                    connection_type.clone(),
                    user_id.clone(),
                    client_id.clone(),
                    frame.clone(),
                ),
                false,
            )
            .await?;
        Ok(DeliveryReport {
            local_sessions: sent,
            remote_nodes,
            remote_failures,
        })
    }

    // Send one frame to one exact session locally or through the cluster 本地或经由集群向一条精确会话发送一帧
    pub async fn send_to_session(
        &self,
        session_id: &SessionId,
        frame: OutboundFrame,
    ) -> Result<DeliveryReport> {
        self.validate_frame(&frame)?;
        if frame.kind == FrameKind::Close {
            return self.disconnect_session(session_id, frame.payload).await;
        }
        if let Some(session) = self.get_session(session_id)? {
            let sent = usize::from(self.enqueue_async(&session, frame).await.is_ok());
            return Ok(DeliveryReport {
                local_sessions: sent,
                remote_nodes: 0,
                remote_failures: 0,
            });
        }

        let Some(cluster) = &self.inner.cluster else {
            return Ok(DeliveryReport::default());
        };
        if !self.inner.config.cluster.enabled {
            return Ok(DeliveryReport::default());
        }

        let Some(route) = presence_operation(
            "presence session lookup",
            cluster.presence.locate_session(session_id),
        )
        .await?
        else {
            return Ok(DeliveryReport::default());
        };
        if route.node_id == self.inner.config.node_id {
            return Ok(DeliveryReport::default());
        }
        let (remote_nodes, remote_failures) = self
            .publish_grouped_remote_routes(
                vec![route],
                ClusterEnvelope::new_for_session(session_id.clone(), frame.clone()),
                false,
            )
            .await?;
        Ok(DeliveryReport {
            local_sessions: 0,
            remote_nodes,
            remote_failures,
        })
    }

    // Resolve each local user once without publishing to the cluster 按用户去重后投递至本地会话，不发布集群消息
    pub async fn send_to_local_users_in(
        &self,
        connection_type: impl Into<ConnectionType>,
        users: impl IntoIterator<Item = impl Into<UserId>>,
        frame: OutboundFrame,
    ) -> Result<DeliveryReport> {
        self.validate_frame(&frame)?;
        let connection_type = connection_type.into();
        let users: HashSet<UserId> = users.into_iter().map(Into::into).collect();
        let sessions = users
            .into_iter()
            .flat_map(|user| self.sessions_for_user(&connection_type, &user))
            .filter(|session| session.was_admitted() && !session.is_closed())
            .collect();
        self.deliver_local_group(sessions, frame).await
    }

    // Ignore duplicate, missing and out-of-scope local session ids 忽略重复、不存在和其他连接体系的会话标识
    pub async fn send_to_local_sessions_in(
        &self,
        connection_type: impl Into<ConnectionType>,
        sessions: &[SessionId],
        frame: OutboundFrame,
    ) -> Result<DeliveryReport> {
        self.validate_frame(&frame)?;
        let connection_type = connection_type.into();
        let ids = sessions.iter().cloned().collect();
        let sessions = self.local_targets(&connection_type, ids);
        self.deliver_local_group(sessions, frame).await
    }

    // Resolve membership snapshots after releasing the room lock 在释放房间锁后解析成员快照
    pub(super) fn local_targets(
        &self,
        connection_type: &ConnectionType,
        ids: HashSet<SessionId>,
    ) -> Vec<Session> {
        ids.into_iter()
            .filter_map(|id| {
                self.inner
                    .registry
                    .by_session
                    .get(&id)
                    .map(|entry| entry.value().clone())
            })
            .filter(|session| {
                session.connection_type() == connection_type
                    && session.was_admitted()
                    && !session.is_closed()
            })
            .collect()
    }

    // Use ordinary queue cleanup and route Close through session removal 复用队列清理逻辑，关闭帧走会话注销流程
    pub(super) async fn deliver_local_group(
        &self,
        sessions: Vec<Session>,
        frame: OutboundFrame,
    ) -> Result<DeliveryReport> {
        let local_sessions = if frame.kind == FrameKind::Close {
            self.unregister_local_sessions_with_cause(sessions, close_frame_cause(&frame, None))
                .await?
        } else {
            self.enqueue_local_sessions_async(sessions, frame).await
        };
        Ok(DeliveryReport {
            local_sessions,
            ..DeliveryReport::default()
        })
    }

    // Send a frame to every local session of one user 向某个用户的全部本地会话发送一帧
    pub fn send_local(
        &self,
        connection_type: &ConnectionType,
        user_id: &UserId,
        frame: OutboundFrame,
    ) -> Result<usize> {
        self.validate_frame(&frame)?;
        let sessions = self.sessions_for_user(connection_type, user_id);
        let mut sent = 0;
        for session in sessions {
            if self.enqueue(&session, frame.clone()).is_ok() {
                sent += 1;
            }
        }
        Ok(sent)
    }

    // Send a frame to every local session of one user-client key 向某个用户客户端键的全部本地会话发送一帧
    pub(super) fn send_local_to_client_key(
        &self,
        client_key: &ClientRouteKey,
        frame: OutboundFrame,
    ) -> Result<usize> {
        let sessions = self.inner.registry.sessions_for_client_key(client_key);
        let mut sent = 0;
        for session in sessions {
            if self.enqueue(&session, frame.clone()).is_ok() {
                sent += 1;
            }
        }
        Ok(sent)
    }

    // Send a frame to one local client key and await failed-session cleanup 向本地客户端键发送一帧并等待失败会话清理
    async fn send_local_to_client_key_async(
        &self,
        client_key: &ClientRouteKey,
        frame: OutboundFrame,
    ) -> Result<usize> {
        let sessions = self.inner.registry.sessions_for_client_key(client_key);
        Ok(self.enqueue_local_sessions_async(sessions, frame).await)
    }

    // Queue one frame and update runtime counters 入队一帧并更新运行计数
    pub(super) fn enqueue(&self, session: &Session, frame: OutboundFrame) -> Result<()> {
        self.validate_frame(&frame)?;
        if frame.kind == FrameKind::Close {
            let cause = DisconnectCause::ServerRequested {
                reason: String::from_utf8_lossy(&frame.payload).into_owned(),
            };
            self.remove_local_session_with_cause(session, cause);
            return Ok(());
        }

        if !session.was_admitted() {
            return Err(RustWingError::SessionClosed);
        }
        if let Err(error) = session.enqueue(frame) {
            let cause = enqueue_failure_cause(&error);
            self.remove_local_session_with_cause(session, cause);
            return Err(error);
        }
        Ok(())
    }

    // Queue one frame and await complete cleanup when the session can no longer write 入队一帧并在会话无法继续写入时等待完整清理
    async fn enqueue_async(&self, session: &Session, frame: OutboundFrame) -> Result<()> {
        self.validate_frame(&frame)?;
        if frame.kind == FrameKind::Close {
            let cause = close_frame_cause(&frame, None);
            self.unregister_with_cause(session, cause).await?;
            return Ok(());
        }

        if !session.was_admitted() {
            return Err(RustWingError::SessionClosed);
        }
        if let Err(error) = session.enqueue(frame) {
            let cause = enqueue_failure_cause(&error);
            self.unregister_with_cause(session, cause).await?;
            return Err(error);
        }
        Ok(())
    }

    // Queue one frame for local sessions and await failed-session cleanup 向本地会话入队一帧并等待失败会话清理
    async fn enqueue_local_sessions_async(
        &self,
        sessions: Vec<Session>,
        frame: OutboundFrame,
    ) -> usize {
        let mut sent = 0;
        let mut failed = Vec::new();
        // Finish all local enqueues before waiting for any backend cleanup 等待任何后端清理前先完成全部本地入队
        for session in sessions {
            if !session.was_admitted() {
                continue;
            }
            match session.enqueue(frame.clone()) {
                Ok(()) => {
                    sent += 1;
                }
                Err(error) => {
                    if self.remove_local_session_and_queue_cleanup(
                        &session,
                        enqueue_failure_cause(&error),
                    ) {
                        failed.push(session);
                    }
                }
            }
        }
        let mut failed = failed.into_iter();
        let mut cleanup = JoinSet::new();
        loop {
            while cleanup.len() < LOCAL_CLEANUP_CONCURRENCY {
                let Some(session) = failed.next() else {
                    break;
                };
                let wing = self.clone();
                cleanup.spawn(async move { wing.remove_queued_session_presence(&session).await });
            }
            if cleanup.join_next().await.is_none() {
                break;
            }
        }
        sent
    }

    async fn send_to_user_inner(
        &self,
        connection_type: impl Into<ConnectionType>,
        user_id: impl Into<UserId>,
        frame: OutboundFrame,
    ) -> Result<DeliveryReport> {
        let connection_type = connection_type.into();
        let user_id = user_id.into();
        self.validate_frame(&frame)?;
        if frame.kind == FrameKind::Close {
            return self
                .disconnect_user_in(connection_type, user_id, frame.payload)
                .await;
        }
        let sessions = self.sessions_for_user(&connection_type, &user_id);
        let sent = self
            .enqueue_local_sessions_async(sessions, frame.clone())
            .await;

        let Some(cluster) = &self.inner.cluster else {
            return Ok(DeliveryReport {
                local_sessions: sent,
                remote_nodes: 0,
                remote_failures: 0,
            });
        };
        if !self.inner.config.cluster.enabled {
            return Ok(DeliveryReport {
                local_sessions: sent,
                remote_nodes: 0,
                remote_failures: 0,
            });
        }

        let routes = presence_operation(
            "presence user lookup",
            cluster.presence.locate(&connection_type, &user_id),
        )
        .await
        .map_err(|error| error.with_local_delivery(sent))?;
        let (remote_nodes, remote_failures) = self
            .publish_grouped_remote_routes(
                routes,
                ClusterEnvelope::new(connection_type.clone(), user_id.clone(), frame.clone()),
                false,
            )
            .await?;
        Ok(DeliveryReport {
            local_sessions: sent,
            remote_nodes,
            remote_failures,
        })
    }

    // Deliver a received cluster envelope locally and await complete session cleanup 在本地投递集群信封并等待会话完整清理
    pub async fn handle_cluster_envelope_async(&self, envelope: ClusterEnvelope) -> Result<usize> {
        let frame = OutboundFrame {
            kind: envelope.frame_kind,
            payload: envelope.payload,
        };
        self.validate_frame(&frame)?;
        // Resolve only this node's recipients, never republish 仅选择本节点的接收会话，不转发入站信封
        let sessions = match &envelope.target {
            ClusterTarget::Rooms {
                connection_type,
                rooms,
                excluded,
            } => {
                self.cluster_room_sessions(connection_type, rooms, excluded.as_ref())
                    .await?
            }
            target => self.sessions_for_cluster_target(target)?,
        };
        if frame.kind == FrameKind::Close {
            let cause = close_frame_cause(&frame, envelope.disconnect_cause);
            return self
                .unregister_local_sessions_with_cause(sessions, cause)
                .await;
        }

        Ok(self.enqueue_local_sessions_async(sessions, frame).await)
    }

    // Deliver a received cluster envelope locally 在本地投递收到的集群信封
    pub fn handle_cluster_envelope(&self, envelope: ClusterEnvelope) -> Result<usize> {
        // Cluster room delivery requires an asynchronous ownership check 集群房间需要异步核对路由归属
        if matches!(envelope.target, ClusterTarget::Rooms { .. })
            && self.inner.cluster.is_some()
            && self.config().cluster.enabled
        {
            return Err(RustWingError::Cluster(
                "use handle_cluster_envelope_async for cluster rooms".into(),
            ));
        }
        let disconnect_cause = envelope.disconnect_cause.clone();
        let target = envelope.target.clone();
        let frame = envelope.into_frame();
        self.validate_frame(&frame)?;
        if frame.kind == FrameKind::Close {
            let cause = close_frame_cause(&frame, disconnect_cause);
            let sessions = self.sessions_for_cluster_target(&target)?;
            let removed = sessions
                .into_iter()
                .filter(|session| self.remove_local_session_with_cause(session, cause.clone()))
                .count();
            return Ok(removed);
        }

        match target {
            ClusterTarget::User {
                connection_type,
                user_id,
            } => self.send_local(&connection_type, &user_id, frame),
            ClusterTarget::Client {
                connection_type,
                user_id,
                client_id,
            } => {
                let client_key = ClientRouteKey::new(connection_type, user_id, client_id);
                self.send_local_to_client_key(&client_key, frame)
            }
            ClusterTarget::Session { session_id } => {
                let Some(session) = self.get_session(&session_id)? else {
                    return Ok(0);
                };
                Ok(usize::from(self.enqueue(&session, frame).is_ok()))
            }
            ClusterTarget::Rooms { .. } => {
                let sessions = self.sessions_for_cluster_target(&target)?;
                Ok(sessions
                    .iter()
                    .filter(|session| self.enqueue(session, frame.clone()).is_ok())
                    .count())
            }
            ClusterTarget::Broadcast { connection_type } => {
                self.broadcast_local_by_connection_type(&connection_type, frame)
            }
            ClusterTarget::BroadcastAll => self.broadcast_local(frame),
        }
    }

    // Resolve local sessions addressed by one cluster target 解析一个集群目标对应的本地会话
    fn sessions_for_cluster_target(&self, target: &ClusterTarget) -> Result<Vec<Session>> {
        match target {
            ClusterTarget::User {
                connection_type,
                user_id,
            } => Ok(self.sessions_for_user(connection_type, user_id)),
            ClusterTarget::Client {
                connection_type,
                user_id,
                client_id,
            } => {
                let client_key = ClientRouteKey::new(
                    connection_type.clone(),
                    user_id.clone(),
                    client_id.clone(),
                );
                Ok(self.inner.registry.sessions_for_client_key(&client_key))
            }
            ClusterTarget::Session { session_id } => {
                Ok(self.get_session(session_id)?.into_iter().collect())
            }
            ClusterTarget::Rooms {
                connection_type,
                rooms,
                excluded,
            } => {
                let ids =
                    self.room_targets(connection_type, rooms.iter().cloned(), excluded.as_ref());
                Ok(self.local_targets(connection_type, ids))
            }
            ClusterTarget::Broadcast { connection_type } => Ok(self
                .inner
                .registry
                .sessions_for_connection_type(connection_type)),
            ClusterTarget::BroadcastAll => Ok(self.all_sessions()),
        }
    }

    // Remove local sessions with one exact cause and await Presence cleanup 使用同一精确原因移除本地会话并等待 Presence 清理
    async fn unregister_local_sessions_with_cause(
        &self,
        sessions: Vec<Session>,
        cause: DisconnectCause,
    ) -> Result<usize> {
        let mut removed = 0;
        for session in sessions {
            removed += usize::from(self.unregister_with_cause(&session, cause.clone()).await?);
        }
        Ok(removed)
    }
}

// Convert a close frame and optional cluster metadata into one exact cause 将关闭帧和可选集群元数据转换为精确原因
fn close_frame_cause(frame: &OutboundFrame, cause: Option<DisconnectCause>) -> DisconnectCause {
    cause.unwrap_or_else(|| DisconnectCause::ServerRequested {
        reason: String::from_utf8_lossy(&frame.payload).into_owned(),
    })
}

// Convert a local enqueue failure into a typed disconnect cause 将本地入队失败转换为类型化断开原因
pub(super) fn enqueue_failure_cause(error: &RustWingError) -> DisconnectCause {
    match error {
        RustWingError::QueueFull => DisconnectCause::OutboundQueueFull,
        RustWingError::SessionClosed => DisconnectCause::OutboundReceiverClosed,
        _ => DisconnectCause::TransportError {
            message: error.to_string(),
        },
    }
}

impl RustWing {
    // Broadcast a frame to every local session 广播一帧到所有本地会话
    pub fn broadcast_local(&self, frame: OutboundFrame) -> Result<usize> {
        self.validate_frame(&frame)?;
        let sessions = self.all_sessions();
        let mut sent = 0;
        for session in sessions {
            if self.enqueue(&session, frame.clone()).is_ok() {
                sent += 1;
            }
        }
        Ok(sent)
    }

    // Broadcast a frame to every default-system session 广播一帧到默认连接体系的全部会话
    pub async fn broadcast(&self, frame: OutboundFrame) -> Result<DeliveryReport> {
        self.broadcast_in(ConnectionType::default(), frame).await
    }

    // Broadcast a frame to every session in one connection system 广播一帧到某个连接体系的全部会话
    pub async fn broadcast_in(
        &self,
        connection_type: impl Into<ConnectionType>,
        frame: OutboundFrame,
    ) -> Result<DeliveryReport> {
        self.validate_frame(&frame)?;
        let connection_type = connection_type.into();
        if frame.kind == FrameKind::Close {
            return self.disconnect_all_in(connection_type, frame.payload).await;
        }
        let sessions = self
            .inner
            .registry
            .sessions_for_connection_type(&connection_type);
        let sent = self
            .enqueue_local_sessions_async(sessions, frame.clone())
            .await;
        let nodes = self
            .broadcast_nodes(Some(&connection_type))
            .await
            .map_err(|error| error.with_local_delivery(sent))?;
        let (remote_nodes, remote_failures) = self
            .publish_remote_nodes(
                nodes,
                ClusterEnvelope::new_for_broadcast(connection_type, frame.clone()),
                false,
            )
            .await?;
        Ok(DeliveryReport {
            local_sessions: sent,
            remote_nodes,
            remote_failures,
        })
    }

    // Broadcast a frame to every local and remote session 广播一帧到全部本地与远程会话
    pub async fn broadcast_all(&self, frame: OutboundFrame) -> Result<DeliveryReport> {
        self.validate_frame(&frame)?;
        if frame.kind == FrameKind::Close {
            return self.disconnect_all(frame.payload).await;
        }
        let sent = self
            .enqueue_local_sessions_async(self.all_sessions(), frame.clone())
            .await;
        let nodes = self
            .broadcast_nodes(None)
            .await
            .map_err(|error| error.with_local_delivery(sent))?;
        let (remote_nodes, remote_failures) = self
            .publish_remote_nodes(
                nodes,
                ClusterEnvelope::new_for_broadcast_all(frame.clone()),
                false,
            )
            .await?;
        Ok(DeliveryReport {
            local_sessions: sent,
            remote_nodes,
            remote_failures,
        })
    }

    // Broadcast a frame to every local session in one connection system 广播一帧到某个连接体系的全部本地会话
    pub fn broadcast_local_by_connection_type(
        &self,
        connection_type: &ConnectionType,
        frame: OutboundFrame,
    ) -> Result<usize> {
        self.validate_frame(&frame)?;
        let sessions = self
            .inner
            .registry
            .sessions_for_connection_type(connection_type);
        let mut sent = 0;
        for session in sessions {
            if self.enqueue(&session, frame.clone()).is_ok() {
                sent += 1;
            }
        }
        Ok(sent)
    }

    // Load distinct broadcast destination nodes 加载去重后的广播目标节点
    pub(super) async fn broadcast_nodes(
        &self,
        connection_type: Option<&ConnectionType>,
    ) -> Result<Vec<crate::identity::NodeId>> {
        let Some(cluster) = &self.inner.cluster else {
            return Ok(Vec::new());
        };
        if !self.inner.config.cluster.enabled {
            return Ok(Vec::new());
        }

        presence_operation(
            "presence broadcast lookup",
            cluster.presence.broadcast_nodes(connection_type),
        )
        .await
    }

    // Publish one cluster envelope and update runtime counters 发布一个集群信封并更新运行计数
    pub(crate) async fn publish_cluster_envelope(
        &self,
        node_id: &crate::identity::NodeId,
        envelope: ClusterEnvelope,
    ) -> Result<()> {
        let Some(cluster) = &self.inner.cluster else {
            return Ok(());
        };
        let started = std::time::Instant::now();
        let result = tokio::time::timeout(
            CLUSTER_PUBLISH_TIMEOUT,
            cluster.publisher.publish(node_id, envelope),
        )
        .await
        .unwrap_or(Err(RustWingError::Timeout("cluster publish")));
        match result {
            Ok(()) => {
                self.inner.stats.record_cluster_publish_success();
                tracing::debug!(event = "cluster_publish_completed", node_id = %self.config().node_id, target_node_id = %node_id,
                    elapsed_ms = started.elapsed().as_secs_f64() * 1000.0, "cluster publish completed");
                Ok(())
            }
            Err(error) => {
                self.inner.stats.record_cluster_publish_failed();
                tracing::warn!(event = "cluster_publish_failed", node_id = %self.config().node_id, target_node_id = %node_id,
                    error_kind = error.kind(), elapsed_ms = started.elapsed().as_secs_f64() * 1000.0, "cluster publish failed");
                Err(error)
            }
        }
    }

    // Publish grouped remote routes and keep going after node failures 按节点分组发布远端路由并在节点失败后继续
    pub(super) async fn publish_grouped_remote_routes(
        &self,
        routes: Vec<Route>,
        envelope: ClusterEnvelope,
        include_current_node: bool,
    ) -> Result<(usize, usize)> {
        self.publish_remote_nodes(
            routes.into_iter().map(|route| route.node_id),
            envelope,
            include_current_node,
        )
        .await
    }

    pub(super) async fn publish_remote_nodes(
        &self,
        nodes: impl IntoIterator<Item = crate::identity::NodeId> + Send,
        envelope: ClusterEnvelope,
        include_current_node: bool,
    ) -> Result<(usize, usize)> {
        if self.inner.cluster.is_none() || !self.inner.config.cluster.enabled {
            return Ok((0, 0));
        }

        let nodes = nodes
            .into_iter()
            .filter(|node| include_current_node || node != &self.inner.config.node_id)
            .collect::<HashSet<_>>();

        let mut remote_nodes = 0;
        let mut remote_failures = 0;
        let mut nodes = nodes.into_iter();
        // Dropping the set aborts backend work when the caller cancels 释放任务集会在调用者取消时中止后端工作
        let mut pending = JoinSet::new();
        loop {
            while pending.len() < CLUSTER_PUBLISH_CONCURRENCY {
                let Some(node_id) = nodes.next() else {
                    break;
                };
                let wing = self.clone();
                let envelope = envelope.clone();
                pending
                    .spawn(async move { wing.publish_cluster_envelope(&node_id, envelope).await });
            }
            match pending.join_next().await {
                Some(Ok(Ok(()))) => remote_nodes += 1,
                Some(Ok(Err(_))) => remote_failures += 1,
                Some(Err(_)) => {
                    self.inner.stats.record_cluster_publish_failed();
                    remote_failures += 1;
                }
                None => break,
            }
        }

        Ok((remote_nodes, remote_failures))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use async_trait::async_trait;
    use tokio::sync::{Semaphore, mpsc};

    use crate::{
        Cluster, ClusterEnvelope, MemoryPresenceStore, NodeId, NodePublisher, OutboundFrame,
        Result, RustWingConfig,
    };

    use super::RustWing;

    struct ActivePublish(Arc<AtomicUsize>);

    impl Drop for ActivePublish {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::AcqRel);
        }
    }

    // Hold publishes until explicitly released, including cancellation observation 挂起发布直到显式释放，并观察取消
    struct GatedPublisher {
        started: mpsc::Sender<NodeId>,
        release: Arc<Semaphore>,
        active: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl NodePublisher for GatedPublisher {
        async fn publish(&self, node: &NodeId, _envelope: ClusterEnvelope) -> Result<()> {
            self.active.fetch_add(1, Ordering::AcqRel);
            let _active = ActivePublish(self.active.clone());
            self.started.send(node.clone()).await.unwrap();
            match node.as_str() {
                "healthy" => return Ok(()),
                "failed" => return Err(crate::RustWingError::Cluster("publish rejected".into())),
                _ => {}
            }
            self.release.acquire().await.unwrap().forget();
            Ok(())
        }
    }

    async fn gated_wing() -> (
        RustWing,
        mpsc::Receiver<NodeId>,
        Arc<Semaphore>,
        Arc<AtomicUsize>,
    ) {
        let (started, receiver) = mpsc::channel(64);
        let release = Arc::new(Semaphore::new(0));
        let active = Arc::new(AtomicUsize::new(0));
        let wing = RustWing::with_cluster_checked(
            RustWingConfig::default()
                .with_cluster_enabled(true)
                .with_maintenance_enabled(false),
            Some(Cluster::new(
                MemoryPresenceStore::new(),
                GatedPublisher {
                    started,
                    release: release.clone(),
                    active: active.clone(),
                },
            )),
        )
        .await
        .unwrap();
        (wing, receiver, release, active)
    }

    // Stalled nodes must not serialize a fanout or create unlimited tasks 停滞节点不得串行阻塞扇出或产生无限任务
    #[tokio::test]
    async fn remote_fanout_runs_concurrently_with_a_bound() {
        let (wing, mut started, release, active) = gated_wing().await;
        let sending = wing.clone();
        let task = tokio::spawn(async move {
            sending
                .publish_remote_nodes(
                    (0..40).map(|index| NodeId::from(format!("remote-{index}"))),
                    ClusterEnvelope::new_for_broadcast_all(OutboundFrame::text("hello")),
                    false,
                )
                .await
        });
        for _ in 0..16 {
            tokio::time::timeout(Duration::from_secs(1), started.recv())
                .await
                .unwrap()
                .unwrap();
        }
        assert_eq!(active.load(Ordering::Acquire), 16);
        assert!(
            tokio::time::timeout(Duration::from_millis(50), started.recv())
                .await
                .is_err()
        );
        release.add_permits(40);
        let report = tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(report, (40, 0));
        assert_eq!(active.load(Ordering::Acquire), 0);
        wing.shutdown().await.unwrap();
    }

    // Cancelling a delivery must cancel its in-flight backend operations 取消投递必须取消进行中的后端操作
    #[tokio::test]
    async fn cancelled_remote_fanout_drops_in_flight_publishes() {
        let (wing, mut started, _release, active) = gated_wing().await;
        let sending = wing.clone();
        let task = tokio::spawn(async move {
            sending
                .publish_remote_nodes(
                    (0..40).map(|index| NodeId::from(format!("remote-{index}"))),
                    ClusterEnvelope::new_for_broadcast_all(OutboundFrame::text("hello")),
                    false,
                )
                .await
        });
        tokio::time::timeout(Duration::from_secs(1), started.recv())
            .await
            .unwrap()
            .unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        tokio::time::timeout(Duration::from_secs(1), async {
            while active.load(Ordering::Acquire) != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        wing.shutdown().await.unwrap();
    }

    // Healthy delivery completes before a slow peer, with exact partial-failure counts 健康节点先于慢节点完成投递，并精确统计部分失败
    #[tokio::test]
    async fn remote_fanout_isolates_slow_and_failed_nodes() {
        let (wing, mut started, release, _active) = gated_wing().await;
        let sending = wing.clone();
        let current_node = wing.config().node_id.clone();
        let task = tokio::spawn(async move {
            sending
                .publish_remote_nodes(
                    vec![
                        "slow".into(),
                        "healthy".into(),
                        "failed".into(),
                        "healthy".into(),
                        current_node,
                    ],
                    ClusterEnvelope::new_for_broadcast_all(OutboundFrame::text("hello")),
                    false,
                )
                .await
        });
        for _ in 0..3 {
            tokio::time::timeout(Duration::from_secs(1), started.recv())
                .await
                .unwrap()
                .unwrap();
        }
        tokio::time::timeout(Duration::from_secs(1), async {
            while wing
                .stats_snapshot()
                .unwrap()
                .cluster_publishes_success_total
                != 1
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(!task.is_finished());
        release.add_permits(1);
        assert_eq!(task.await.unwrap().unwrap(), (2, 1));
        assert!(started.try_recv().is_err());
        let stats = wing.stats_snapshot().unwrap();
        assert_eq!(stats.cluster_publishes_success_total, 2);
        assert_eq!(stats.cluster_publishes_failed_total, 1);
        wing.shutdown().await.unwrap();
    }
}
