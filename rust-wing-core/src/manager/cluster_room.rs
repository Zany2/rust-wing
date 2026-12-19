use crate::cluster::ClusterEnvelope;
use crate::error::{Result, RustWingError};
use crate::identity::{ConnectionType, RoomId, SessionId};
use crate::protocol::OutboundFrame;
use crate::session::Session;

use super::{DeliveryReport, RustWing};

impl RustWing {
    // Address one room across nodes in the default system 跨节点投递至默认连接体系的房间
    pub async fn send_to_cluster_room(
        &self,
        room: impl Into<RoomId>,
        frame: OutboundFrame,
    ) -> Result<DeliveryReport> {
        self.send_to_cluster_rooms([room], frame).await
    }

    // Address one room across nodes in an explicit system 跨节点投递至指定连接体系的房间
    pub async fn send_to_cluster_room_in(
        &self,
        connection_type: impl Into<ConnectionType>,
        room: impl Into<RoomId>,
        frame: OutboundFrame,
    ) -> Result<DeliveryReport> {
        self.send_to_cluster_rooms_in(connection_type, [room], frame)
            .await
    }

    // Deduplicate the default system's room union on each node 默认体系的房间并集在各节点按会话去重
    pub async fn send_to_cluster_rooms(
        &self,
        rooms: impl IntoIterator<Item = impl Into<RoomId>>,
        frame: OutboundFrame,
    ) -> Result<DeliveryReport> {
        self.send_to_cluster_rooms_in(ConnectionType::default(), rooms, frame)
            .await
    }

    // Send once to each node that owns routes in this system 向该连接体系中拥有路由的每个节点发布一次
    pub async fn send_to_cluster_rooms_in(
        &self,
        connection_type: impl Into<ConnectionType>,
        rooms: impl IntoIterator<Item = impl Into<RoomId>>,
        frame: OutboundFrame,
    ) -> Result<DeliveryReport> {
        self.publish_rooms(connection_type.into(), rooms, None, frame)
            .await
    }

    // Exclude one exact session across the default system 在默认体系跨节点排除一个精确会话
    pub async fn send_to_cluster_rooms_except(
        &self,
        rooms: impl IntoIterator<Item = impl Into<RoomId>>,
        excluded: &SessionId,
        frame: OutboundFrame,
    ) -> Result<DeliveryReport> {
        self.send_to_cluster_rooms_except_in(ConnectionType::default(), rooms, excluded, frame)
            .await
    }

    // Preserve the exclusion on remote nodes too 远端节点同样应用会话排除规则
    pub async fn send_to_cluster_rooms_except_in(
        &self,
        connection_type: impl Into<ConnectionType>,
        rooms: impl IntoIterator<Item = impl Into<RoomId>>,
        excluded: &SessionId,
        frame: OutboundFrame,
    ) -> Result<DeliveryReport> {
        self.publish_rooms(connection_type.into(), rooms, Some(excluded), frame)
            .await
    }

    async fn publish_rooms(
        &self,
        connection_type: ConnectionType,
        rooms: impl IntoIterator<Item = impl Into<RoomId>>,
        excluded: Option<&SessionId>,
        frame: OutboundFrame,
    ) -> Result<DeliveryReport> {
        self.validate_frame(&frame)?;
        let mut rooms: Vec<RoomId> = rooms.into_iter().map(Into::into).collect();
        rooms.sort_unstable();
        rooms.dedup();
        if rooms.is_empty() {
            return Ok(DeliveryReport::default());
        }
        let sessions = self
            .cluster_room_sessions(&connection_type, &rooms, excluded)
            .await?;
        let local = self.deliver_local_group(sessions, frame.clone()).await?;
        let nodes = self
            .broadcast_nodes(Some(&connection_type))
            .await
            .map_err(|error| error.with_local_delivery(local.local_sessions))?;
        let envelope =
            ClusterEnvelope::new_for_rooms(connection_type, rooms, excluded.cloned(), frame);
        let (remote_nodes, remote_failures) =
            self.publish_remote_nodes(nodes, envelope, false).await?;
        Ok(DeliveryReport {
            remote_nodes,
            remote_failures,
            ..local
        })
    }

    // A missed replacement can leave an obsolete local handle 防止漏收替换通知的旧会话收件
    pub(super) async fn cluster_room_sessions(
        &self,
        connection_type: &ConnectionType,
        rooms: &[RoomId],
        excluded: Option<&SessionId>,
    ) -> Result<Vec<Session>> {
        let mut ids = self.room_targets(connection_type, rooms.iter().cloned(), excluded);
        if self.config().cluster.enabled && self.inner.cluster.is_some() {
            let check_lease = || {
                self.inner
                    .runtime
                    .node_lease_healthy()
                    .then_some(())
                    .ok_or_else(|| RustWingError::RuntimeNotReady("node lease unavailable".into()))
            };
            check_lease()?;
            if !ids.is_empty() {
                let live = self.live_session_ids(&ids).await?;
                // A member can leave while the presence read is in flight 查询路由期间成员可能已退房
                let current = self.room_targets(connection_type, rooms.iter().cloned(), excluded);
                ids.retain(|id| live.contains(id) && current.contains(id));
                check_lease()?;
            }
        }
        Ok(self.local_targets(connection_type, ids))
    }
}
