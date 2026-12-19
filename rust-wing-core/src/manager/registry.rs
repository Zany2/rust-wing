use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeSet, HashSet};
use std::hash::{Hash, Hasher};
use std::ops::Bound::{Excluded, Included};
use std::sync::{Arc, Mutex, MutexGuard};

use dashmap::DashMap;
use dashmap::mapref::entry::Entry;

use super::RoomIndex;
use crate::config::{ConnectionPolicy, RustWingConfig};
use crate::identity::{ClientId, ConnectionType, SessionId, UserId};
use crate::session::Session;

// Fixed user-lock shard count keeps coordination bounded 固定用户锁分片数量以保持协调资源有界
const USER_LOCK_SHARDS: usize = 128;

// Local indexes for active sessions 活跃会话的本地索引
pub(super) struct Registry {
    // Direct session lookup by id 按会话标识直接查找
    pub(super) by_session: DashMap<SessionId, Session>,
    // Local memberships are never shared across managers 房间成员仅属于当前管理器
    pub(super) rooms: Arc<RoomIndex>,
    // Reverse index from connection-user pairs to session ids 连接体系用户组合到会话标识的反向索引
    by_user: DashMap<UserRouteKey, HashSet<SessionId>>,
    // Cross-system references keep metric scrapes independent of session count 跨体系引用计数使指标采集不依赖会话总量
    user_references: DashMap<UserId, usize>,
    // Reverse index from connection-user-client triples to session ids 连接体系用户客户端组合到会话标识的反向索引
    by_client: DashMap<ClientRouteKey, HashSet<SessionId>>,
    // Ordered ids and a stable cursor bound maintenance work to the requested batch 有序标识与稳定游标将维护开销限制在请求批次内
    maintenance: Mutex<MaintenanceIndex>,
    // Short critical sections protecting all indexes for one user 保护单个用户全部索引的短临界区
    mutation_locks: Box<[Mutex<()>]>,
    // Async operations serialized for one user 同一用户串行化的异步操作
    operation_locks: Box<[tokio::sync::Mutex<()>]>,
}

// Keep the cursor valid even when its session is removed 游标对应会话被删除后仍可继续扫描
#[derive(Default)]
struct MaintenanceIndex {
    ids: BTreeSet<SessionId>,
    cursor: Option<SessionId>,
    // New connections join the next cycle so continuous arrivals cannot postpone revisits 新连接加入下一轮，避免持续接入推迟已有会话复查
    cycle_end: Option<SessionId>,
}

// User routing key scoped by connection system 按连接体系隔离的用户路由键
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct UserRouteKey {
    // Connection system identifier 连接体系标识
    connection_type: ConnectionType,
    // Owning user identifier 所属用户标识
    user_id: UserId,
}

// User and optional client routing key 用户与可选客户端路由键
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct ClientRouteKey {
    // Connection system identifier 连接体系标识
    connection_type: ConnectionType,
    // Owning user identifier 所属用户标识
    user_id: UserId,
    // Optional client identifier 可选客户端标识
    client_id: Option<ClientId>,
}

impl Registry {
    // Return the async operation lock assigned to one connection-user key 返回连接体系用户键对应的异步操作锁
    pub(super) fn operation_lock(
        &self,
        connection_type: &ConnectionType,
        user_id: &UserId,
    ) -> &tokio::sync::Mutex<()> {
        &self.operation_locks[user_lock_index(connection_type, user_id)]
    }

    // Insert a session and optionally replace existing user sessions 插入会话并按需替换用户旧会话
    pub(super) fn insert(&self, session: Session, config: &RustWingConfig) -> Vec<Session> {
        let _mutation_guard = self.mutation_guard(session.connection_type(), session.user_id());
        let user_key = UserRouteKey::from_session(&session);
        let session_id = session.id().clone();
        let client_key = ClientRouteKey::from_session(&session);
        let policy = config.policy_for(session.connection_type());

        // Select displaced ids while the user mutation lock is held 在用户变更锁保护下选择被替换标识
        let replaced_ids = match policy {
            ConnectionPolicy::UniqueUser => self.session_ids_for_user_key(&user_key),
            ConnectionPolicy::UniqueClient => self.session_ids_for_client_key(&client_key),
            ConnectionPolicy::MultiSession => Vec::new(),
        };
        // Remove displaced sessions from every index before adding the new session 新会话加入前从全部索引移除被替换会话
        let replaced = replaced_ids
            .into_iter()
            .filter_map(|id| {
                self.by_session.remove(&id).map(|(_, session)| {
                    self.remove_indexes(&session);
                    session
                })
            })
            .collect::<Vec<_>>();
        // Store the new session in the primary index 将新会话写入主索引
        self.by_session.insert(session_id.clone(), session);
        self.insert_indexes(user_key, client_key, session_id);
        replaced
    }

    // Remove one exact session from both indexes 从两个索引中移除一个精确会话
    pub(super) fn remove(&self, session: &Session) -> Option<Session> {
        self.remove_if(session, |_| true)
    }

    // Check the current entry under the same lock as removal 在移除所持的同一把锁下检查当前条目
    pub(super) fn remove_if(
        &self,
        session: &Session,
        predicate: impl FnOnce(&Session) -> bool,
    ) -> Option<Session> {
        let _mutation_guard = self.mutation_guard(session.connection_type(), session.user_id());
        let (_, removed) = self
            .by_session
            .remove_if(session.id(), |_, current| predicate(current))?;
        self.remove_indexes(&removed);
        Some(removed)
    }

    // Snapshot all local sessions for one user 获取某个用户的全部本地会话快照
    pub(super) fn sessions_for_user(
        &self,
        connection_type: &ConnectionType,
        user_id: &UserId,
    ) -> Vec<Session> {
        let user_key = UserRouteKey::new(connection_type.clone(), user_id.clone());
        // Copy session ids before looking up sessions 先复制会话标识再查询会话
        let session_ids = self
            .by_user
            .get(&user_key)
            .map(|ids| ids.iter().cloned().collect::<Vec<_>>())
            .unwrap_or_default();

        session_ids
            .into_iter()
            .filter_map(|id| {
                self.by_session
                    .get(&id)
                    .map(|session| session.value().clone())
            })
            .collect()
    }

    // Snapshot all local sessions for one user-client key 获取某个用户客户端键的全部本地会话快照
    pub(super) fn sessions_for_client_key(&self, client_key: &ClientRouteKey) -> Vec<Session> {
        let session_ids = self.session_ids_for_client_key(client_key);
        session_ids
            .into_iter()
            .filter_map(|id| {
                self.by_session
                    .get(&id)
                    .map(|session| session.value().clone())
            })
            .collect()
    }

    // Snapshot every local session 获取所有本地会话快照
    pub(super) fn all_sessions(&self) -> Vec<Session> {
        self.by_session
            .iter()
            .map(|entry| entry.value().clone())
            .collect()
    }

    // Count unique users across local sessions 统计本地会话中的去重用户数
    pub(super) fn user_count(&self) -> usize {
        self.user_references.len()
    }

    // Seek directly into a fixed scan cycle and visit at most limit ids 直接定位到固定扫描轮次中，最多访问 limit 个标识
    pub(super) fn next_maintenance_sessions(&self, limit: usize) -> Vec<Session> {
        if limit == 0 {
            return Vec::new();
        }
        let ids = {
            let mut maintenance = self
                .maintenance
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let Some(end) = maintenance
                .cycle_end
                .clone()
                .or_else(|| maintenance.ids.last().cloned())
            else {
                maintenance.cursor = None;
                return Vec::new();
            };
            maintenance.cycle_end = Some(end.clone());
            let ids = match &maintenance.cursor {
                Some(cursor) => maintenance
                    .ids
                    .range((Excluded(cursor), Included(&end)))
                    .take(limit)
                    .cloned()
                    .collect::<Vec<_>>(),
                None => maintenance
                    .ids
                    .range(..=&end)
                    .take(limit)
                    .cloned()
                    .collect(),
            };
            let finished = ids.last().is_none_or(|last| {
                maintenance
                    .ids
                    .range((Excluded(last), Included(&end)))
                    .next()
                    .is_none()
            });
            if finished {
                maintenance.cursor = None;
                maintenance.cycle_end = None;
            } else {
                maintenance.cursor = ids.last().cloned();
            }
            ids
        };
        // Release the maintenance lock before acquiring any DashMap shard 读取 DashMap 分片前释放维护锁
        ids.into_iter()
            .filter_map(|id| {
                self.by_session
                    .get(&id)
                    .map(|session| session.value().clone())
            })
            .collect()
    }

    // List sessions in one connection system 列出某个连接体系中的全部会话
    pub(super) fn sessions_for_connection_type(
        &self,
        connection_type: &ConnectionType,
    ) -> Vec<Session> {
        self.by_session
            .iter()
            .filter(|entry| entry.value().connection_type() == connection_type)
            .map(|entry| entry.value().clone())
            .collect()
    }

    // Snapshot session ids for one user 获取某个用户的会话标识快照
    fn session_ids_for_user_key(&self, user_key: &UserRouteKey) -> Vec<SessionId> {
        self.by_user
            .get(user_key)
            .map(|ids| ids.iter().cloned().collect::<Vec<_>>())
            .unwrap_or_default()
    }

    // Snapshot session ids for one user-client key 获取某个用户客户端键的会话标识快照
    fn session_ids_for_client_key(&self, client_key: &ClientRouteKey) -> Vec<SessionId> {
        self.by_client
            .get(client_key)
            .map(|ids| ids.iter().cloned().collect::<Vec<_>>())
            .unwrap_or_default()
    }

    // Lock the short index-mutation section for one user 锁定单个用户的短索引变更临界区
    pub(super) fn mutation_guard(
        &self,
        connection_type: &ConnectionType,
        user_id: &UserId,
    ) -> MutexGuard<'_, ()> {
        self.mutation_locks[user_lock_index(connection_type, user_id)]
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }

    // Add one session id to reverse indexes 将一个会话标识加入反向索引
    fn insert_indexes(
        &self,
        user_key: UserRouteKey,
        client_key: ClientRouteKey,
        session_id: SessionId,
    ) {
        let user_id = user_key.user_id.clone();
        let inserted = self
            .by_user
            .entry(user_key)
            .or_default()
            .insert(session_id.clone());
        if inserted {
            *self.user_references.entry(user_id).or_default() += 1;
        }
        self.by_client
            .entry(client_key)
            .or_default()
            .insert(session_id.clone());
        self.maintenance
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .ids
            .insert(session_id);
    }

    // Remove one exact session id from reverse indexes 从反向索引移除一个精确会话标识
    fn remove_indexes(&self, session: &Session) {
        session.clear_rooms();
        let user_key = UserRouteKey::from_session(session);
        let session_id = session.id().clone();
        let client_key = ClientRouteKey::from_session(session);

        // Remove the session id from the user's reverse index 从用户反向索引中移除会话标识
        let should_prune_user = match self.by_user.entry(user_key.clone()) {
            Entry::Occupied(mut entry) => {
                let ids = entry.get_mut();
                ids.remove(&session_id);
                ids.is_empty()
            }
            Entry::Vacant(_) => false,
        };
        // Drop empty user buckets after the entry guard is gone 在 entry guard 释放后清理空用户桶
        if should_prune_user {
            self.by_user.remove(&user_key);
        }

        // Remove the session id from the client reverse index 从客户端反向索引移除会话标识
        let should_prune_client = match self.by_client.entry(client_key.clone()) {
            Entry::Occupied(mut entry) => {
                let ids = entry.get_mut();
                ids.remove(&session_id);
                ids.is_empty()
            }
            Entry::Vacant(_) => false,
        };
        if should_prune_client {
            self.by_client.remove(&client_key);
        }
        self.maintenance
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .ids
            .remove(&session_id);
        if let Entry::Occupied(mut entry) = self.user_references.entry(session.user_id().clone()) {
            if *entry.get() == 1 {
                entry.remove();
            } else {
                *entry.get_mut() -= 1;
            }
        }
    }
}

impl Default for Registry {
    fn default() -> Self {
        Self {
            by_session: DashMap::new(),
            rooms: Arc::default(),
            by_user: DashMap::new(),
            user_references: DashMap::new(),
            by_client: DashMap::new(),
            maintenance: Mutex::new(MaintenanceIndex::default()),
            mutation_locks: (0..USER_LOCK_SHARDS)
                .map(|_| Mutex::new(()))
                .collect::<Vec<_>>()
                .into_boxed_slice(),
            operation_locks: (0..USER_LOCK_SHARDS)
                .map(|_| tokio::sync::Mutex::new(()))
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        }
    }
}

// Select one stable lock shard for a connection-user key 为连接体系用户键选择稳定锁分片
fn user_lock_index(connection_type: &ConnectionType, user_id: &UserId) -> usize {
    let mut hasher = DefaultHasher::new();
    connection_type.hash(&mut hasher);
    user_id.hash(&mut hasher);
    hasher.finish() as usize % USER_LOCK_SHARDS
}

impl UserRouteKey {
    // Build a key from explicit identity parts 通过显式身份字段构建键
    fn new(connection_type: ConnectionType, user_id: UserId) -> Self {
        Self {
            connection_type,
            user_id,
        }
    }

    // Build a key from a live session 通过活跃会话构建键
    fn from_session(session: &Session) -> Self {
        Self::new(session.connection_type().clone(), session.user_id().clone())
    }
}

impl ClientRouteKey {
    // Build a key from explicit identity parts 通过显式身份字段构建键
    pub(super) fn new(
        connection_type: ConnectionType,
        user_id: UserId,
        client_id: Option<ClientId>,
    ) -> Self {
        Self {
            connection_type,
            user_id,
            client_id,
        }
    }

    // Build a key from a live session 通过活跃会话构建键
    fn from_session(session: &Session) -> Self {
        Self {
            connection_type: session.connection_type().clone(),
            user_id: session.user_id().clone(),
            client_id: session.client_id().cloned(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Registry;
    use crate::{AcceptedSession, ConnectionPolicy, Identity, NodeId, RustWingConfig, SessionId};

    // One user remains unique across systems, repeated inserts, and policy replacements 同一用户跨体系、重复插入及策略替换后仍只计一次
    #[test]
    fn user_counts_follow_exact_session_lifetimes() {
        let registry = Registry::default();
        let config = RustWingConfig::default()
            .with_default_connection_policy(ConnectionPolicy::MultiSession);
        let make = |system, user| {
            AcceptedSession::new(NodeId::from("node"), Identity::new(system, user), 8)
        };
        let first = make("default", "alice");
        let game = make("game", "alice");
        let bob = make("default", "bob");
        for session in [&first.session, &game.session, &bob.session, &first.session] {
            registry.insert(session.clone(), &config);
        }
        assert_eq!(registry.user_count(), 2);
        registry.remove(&first.session).unwrap();
        assert_eq!(registry.user_count(), 2);
        let replacement = make("game", "alice");
        assert_eq!(
            registry
                .insert(replacement.session.clone(), &RustWingConfig::default())
                .len(),
            1
        );
        assert_eq!(registry.user_count(), 2);
        assert!(registry.remove(&game.session).is_none());
        registry.remove(&replacement.session).unwrap();
        assert_eq!(registry.user_count(), 1);
        registry.remove(&bob.session).unwrap();
        assert_eq!(registry.user_count(), 0);
    }

    // Different connection-system locks must still coordinate the global user count 不同连接体系的锁仍必须正确协调全局用户计数
    #[test]
    fn user_counts_survive_concurrent_cross_system_changes() {
        let registry = std::sync::Arc::new(Registry::default());
        let mut tasks = Vec::new();
        for system in 0..8 {
            let registry = registry.clone();
            tasks.push(std::thread::spawn(move || {
                let config = RustWingConfig::default()
                    .with_default_connection_policy(ConnectionPolicy::MultiSession);
                (0..32)
                    .map(|user| {
                        let accepted = AcceptedSession::new(
                            NodeId::from("node"),
                            Identity::new(format!("system-{system}"), format!("user-{user}")),
                            8,
                        );
                        registry.insert(accepted.session.clone(), &config);
                        accepted
                    })
                    .collect::<Vec<_>>()
            }));
        }
        let batches = tasks
            .into_iter()
            .map(|task| task.join().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(registry.user_count(), 32);
        let tasks = batches
            .into_iter()
            .map(|sessions| {
                let registry = registry.clone();
                std::thread::spawn(move || {
                    for accepted in sessions {
                        registry.remove(&accepted.session).unwrap();
                    }
                })
            })
            .collect::<Vec<_>>();
        for task in tasks {
            task.join().unwrap();
        }
        assert_eq!(registry.user_count(), 0);
    }

    fn insert_users(registry: &Registry, count: usize) -> Vec<AcceptedSession> {
        let config = RustWingConfig::default()
            .with_default_connection_policy(ConnectionPolicy::MultiSession);
        let mut sessions = (0..count)
            .map(|index| {
                let accepted = AcceptedSession::new(
                    NodeId::from("node-a"),
                    Identity::default_connection(format!("user-{index}")),
                    8,
                );
                registry.insert(accepted.session.clone(), &config);
                accepted
            })
            .collect::<Vec<_>>();
        sessions.sort_by(|left, right| left.session.id().cmp(right.session.id()));
        sessions
    }

    // Every cycle covers existing ids once and never exceeds its batch limit 每轮完整覆盖已有标识且不超过批次上限
    #[test]
    fn maintenance_batches_cover_each_session_once() {
        let registry = Registry::default();
        let sessions = insert_users(&registry, 7);
        assert!(registry.next_maintenance_sessions(0).is_empty());
        let expected = sessions
            .iter()
            .map(|accepted| accepted.session.id().clone())
            .collect::<Vec<_>>();
        let mut visited = Vec::new();
        for _ in 0..3 {
            let batch = registry.next_maintenance_sessions(3);
            assert!(batch.len() <= 3);
            visited.extend(batch.into_iter().map(|session| session.id().clone()));
        }
        assert_eq!(visited, expected);
        assert_eq!(registry.next_maintenance_sessions(1)[0].id(), &expected[0]);
    }

    // Removed cursors remain usable and policy replacements leave no maintenance ghosts 游标删除后仍可继续，策略替换不遗留维护条目
    #[test]
    fn maintenance_handles_removal_and_replacement() {
        let registry = Registry::default();
        let sessions = insert_users(&registry, 4);
        let first = registry.next_maintenance_sessions(1).pop().unwrap();
        registry.remove(&first).unwrap();
        let remaining = registry.next_maintenance_sessions(10);
        assert_eq!(remaining.len(), 3);
        assert!(remaining.iter().all(|session| session.id() != first.id()));
        let replaced = &sessions[1].session;
        let new = AcceptedSession::new(
            NodeId::from("node-a"),
            Identity::default_connection(replaced.user_id().clone()),
            8,
        );
        assert_eq!(
            registry
                .insert(new.session.clone(), &RustWingConfig::default())
                .len(),
            1
        );
        let ids = registry
            .next_maintenance_sessions(10)
            .into_iter()
            .map(|session| session.id().clone())
            .collect::<Vec<_>>();
        assert!(ids.contains(new.session.id()));
        assert!(!ids.contains(replaced.id()));
        for session in registry.all_sessions() {
            registry.remove(&session);
        }
        assert!(registry.next_maintenance_sessions(10).is_empty());
        assert!(registry.maintenance.lock().unwrap().ids.is_empty());
    }

    // Continuous new tail ids cannot postpone revisiting older sessions 持续新增尾部标识不能推迟旧会话复查
    #[test]
    fn maintenance_finishes_cycle_while_connections_arrive() {
        let registry = Registry::default();
        let sessions = insert_users(&registry, 3);
        let first: SessionId = registry.next_maintenance_sessions(1)[0].id().clone();
        assert_eq!(&first, sessions[0].session.id());
        let mut arrivals = Vec::new();
        for _ in 0..2 {
            arrivals.extend(insert_users(&registry, 10));
            assert_ne!(registry.next_maintenance_sessions(1)[0].id(), &first);
        }
        arrivals.extend(insert_users(&registry, 10));
        assert_eq!(registry.next_maintenance_sessions(1)[0].id(), &first);
    }
}
