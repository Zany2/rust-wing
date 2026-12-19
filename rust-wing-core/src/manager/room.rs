use std::collections::{HashMap, HashSet};
use std::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

use crate::error::{Result, RustWingError};
use crate::identity::{ConnectionType, RoomId, SessionId};
use crate::protocol::OutboundFrame;
use crate::session::{Session, SessionSnapshot};

use super::{DeliveryReport, RustWing};

// Update both directions under one lock, storing only identifiers 双向索引在同一把锁内更新，仅保存标识
#[derive(Default)]
pub(crate) struct RoomIndex(RwLock<Memberships>);

#[derive(Default)]
struct Memberships {
    by_room: HashMap<(ConnectionType, RoomId), HashSet<SessionId>>,
    by_session: HashMap<SessionId, HashSet<RoomId>>,
}

impl Memberships {
    // Prune the room when its last session leaves 最后一个会话退出时清理空房间
    fn remove_member(&mut self, session: &Session, room: RoomId) {
        let key = (session.connection_type().clone(), room);
        if let Some(members) = self.by_room.get_mut(&key) {
            members.remove(session.id());
            if members.is_empty() {
                self.by_room.remove(&key);
            }
        }
    }
}

impl RoomIndex {
    fn read(&self) -> RwLockReadGuard<'_, Memberships> {
        self.0.read().unwrap_or_else(|error| error.into_inner())
    }

    fn write(&self) -> RwLockWriteGuard<'_, Memberships> {
        self.0.write().unwrap_or_else(|error| error.into_inner())
    }

    // Both direct close and registry removal can reach this path 直接关闭与注册表移除均可触发此清理
    pub(crate) fn remove_session(&self, session: &Session) {
        let mut index = self.write();
        if let Some(rooms) = index.by_session.remove(session.id()) {
            for room in rooms {
                index.remove_member(session, room);
            }
        }
    }
}

impl RustWing {
    // Join only an admitted local session, returning false on repeated joins 仅允许已接入的本地会话加入，重复加入返回 false
    pub fn join_room(&self, session: &Session, room: impl Into<RoomId>) -> Result<bool> {
        let room = room.into();
        let registry = &self.inner.registry;
        let _guard = registry.mutation_guard(session.connection_type(), session.user_id());
        if !registry.by_session.contains_key(session.id()) {
            return Err(RustWingError::SessionNotFound);
        }
        let mut index = registry.rooms.write();
        session.track_rooms(&registry.rooms)?;
        if !index
            .by_session
            .entry(session.id().clone())
            .or_default()
            .insert(room.clone())
        {
            return Ok(false);
        }
        index
            .by_room
            .entry((session.connection_type().clone(), room))
            .or_default()
            .insert(session.id().clone());
        Ok(true)
    }

    // Return true only when a membership was removed 仅实际移除成员关系时返回 true
    pub fn leave_room(&self, session: &Session, room: impl Into<RoomId>) -> Result<bool> {
        let room = room.into();
        let mut index = self.inner.registry.rooms.write();
        let Some(rooms) = index.by_session.get_mut(session.id()) else {
            return Ok(false);
        };
        if !rooms.remove(&room) {
            return Ok(false);
        }
        if rooms.is_empty() {
            index.by_session.remove(session.id());
        }
        index.remove_member(session, room);
        Ok(true)
    }

    // List the rooms joined by this exact local session 查询指定本地会话加入的房间
    pub fn list_session_rooms(&self, session: &Session) -> Result<Vec<RoomId>> {
        let mut rooms: Vec<_> = self
            .inner
            .registry
            .rooms
            .read()
            .by_session
            .get(session.id())
            .into_iter()
            .flatten()
            .cloned()
            .collect();
        rooms.sort_unstable();
        Ok(rooms)
    }

    // List nonempty rooms in the default system 列出默认连接体系中的非空房间
    pub fn list_rooms(&self) -> Result<Vec<RoomId>> {
        self.list_rooms_in(ConnectionType::default())
    }

    // List nonempty rooms in one connection system 列出指定连接体系中的非空房间
    pub fn list_rooms_in(&self, connection_type: impl Into<ConnectionType>) -> Result<Vec<RoomId>> {
        let connection_type = connection_type.into();
        let mut rooms: Vec<_> = self
            .inner
            .registry
            .rooms
            .read()
            .by_room
            .keys()
            .filter(|(system, _)| system == &connection_type)
            .map(|(_, room)| room.clone())
            .collect();
        rooms.sort_unstable();
        Ok(rooms)
    }

    // Count session memberships in the default system 统计默认连接体系中房间的会话数
    pub fn room_member_count(&self, room: impl Into<RoomId>) -> Result<usize> {
        self.room_member_count_in(ConnectionType::default(), room)
    }

    // Count sessions, including multiple clients of one user 同一用户的多个会话分别计数
    pub fn room_member_count_in(
        &self,
        connection_type: impl Into<ConnectionType>,
        room: impl Into<RoomId>,
    ) -> Result<usize> {
        let key = (connection_type.into(), room.into());
        Ok(self
            .inner
            .registry
            .rooms
            .read()
            .by_room
            .get(&key)
            .map_or(0, HashSet::len))
    }

    // Snapshot room members in the default system 获取默认连接体系的房间成员快照
    pub fn list_room_sessions(&self, room: impl Into<RoomId>) -> Result<Vec<SessionSnapshot>> {
        self.list_room_sessions_in(ConnectionType::default(), room)
    }

    // Snapshot local room members in one connection system 获取指定连接体系的本地房间成员快照
    pub fn list_room_sessions_in(
        &self,
        connection_type: impl Into<ConnectionType>,
        room: impl Into<RoomId>,
    ) -> Result<Vec<SessionSnapshot>> {
        let connection_type = connection_type.into();
        let ids = self.room_targets(&connection_type, [room], None);
        Ok(self
            .local_targets(&connection_type, ids)
            .into_iter()
            .map(|session| session.snapshot())
            .collect())
    }

    // Resolve the union before looking up sessions or awaiting delivery 先取房间并集，释放索引锁后再查询会话和异步投递
    pub(super) fn room_targets(
        &self,
        connection_type: &ConnectionType,
        rooms: impl IntoIterator<Item = impl Into<RoomId>>,
        excluded: Option<&SessionId>,
    ) -> HashSet<SessionId> {
        let keys: HashSet<_> = rooms
            .into_iter()
            .map(|room| (connection_type.clone(), room.into()))
            .collect();
        let index = self.inner.registry.rooms.read();
        let mut ids = HashSet::new();
        for key in keys {
            if let Some(members) = index.by_room.get(&key) {
                ids.extend(members.iter().cloned());
            }
        }
        if let Some(excluded) = excluded {
            ids.remove(excluded);
        }
        ids
    }

    // Send to one local room in the default system 投递至默认连接体系的一个本地房间
    pub async fn send_to_room(
        &self,
        room: impl Into<RoomId>,
        frame: OutboundFrame,
    ) -> Result<DeliveryReport> {
        self.send_to_room_in(ConnectionType::default(), room, frame)
            .await
    }

    // Send to one local room within the requested system 投递至指定连接体系的一个本地房间
    pub async fn send_to_room_in(
        &self,
        connection_type: impl Into<ConnectionType>,
        room: impl Into<RoomId>,
        frame: OutboundFrame,
    ) -> Result<DeliveryReport> {
        self.send_to_rooms_in(connection_type, [room], frame).await
    }

    // Each local session receives at most one copy across all rooms 默认体系内跨房间按会话去重
    pub async fn send_to_rooms(
        &self,
        rooms: impl IntoIterator<Item = impl Into<RoomId>>,
        frame: OutboundFrame,
    ) -> Result<DeliveryReport> {
        self.send_to_rooms_in(ConnectionType::default(), rooms, frame)
            .await
    }

    // Send to the union of local rooms within one connection system 投递至指定连接体系内多个本地房间的并集
    pub async fn send_to_rooms_in(
        &self,
        connection_type: impl Into<ConnectionType>,
        rooms: impl IntoIterator<Item = impl Into<RoomId>>,
        frame: OutboundFrame,
    ) -> Result<DeliveryReport> {
        self.deliver_rooms(connection_type.into(), rooms, None, frame)
            .await
    }

    // Exclude one session while keeping the user's other clients 排除一个会话，保留同一用户的其他客户端
    pub async fn send_to_rooms_except(
        &self,
        rooms: impl IntoIterator<Item = impl Into<RoomId>>,
        excluded: &SessionId,
        frame: OutboundFrame,
    ) -> Result<DeliveryReport> {
        self.send_to_rooms_except_in(ConnectionType::default(), rooms, excluded, frame)
            .await
    }

    // Exclude one session from a scoped room union 在指定连接体系的房间并集中排除一个会话
    pub async fn send_to_rooms_except_in(
        &self,
        connection_type: impl Into<ConnectionType>,
        rooms: impl IntoIterator<Item = impl Into<RoomId>>,
        excluded: &SessionId,
        frame: OutboundFrame,
    ) -> Result<DeliveryReport> {
        self.deliver_rooms(connection_type.into(), rooms, Some(excluded), frame)
            .await
    }

    async fn deliver_rooms(
        &self,
        connection_type: ConnectionType,
        rooms: impl IntoIterator<Item = impl Into<RoomId>>,
        excluded: Option<&SessionId>,
        frame: OutboundFrame,
    ) -> Result<DeliveryReport> {
        self.validate_frame(&frame)?;
        let ids = self.room_targets(&connection_type, rooms, excluded);
        self.deliver_local_group(self.local_targets(&connection_type, ids), frame)
            .await
    }
}
