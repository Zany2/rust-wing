use std::collections::{HashMap, HashSet};
use std::sync::RwLock;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use rust_wing_core::{
    ConnectionPolicy, ConnectionType, NodeId, NodeLease, Result, Route, RouteClaim, RouteRefresh,
    RustWingError, SessionId, UserId,
};

use crate::PresenceStoreAdapter;

// In-memory presence adapter for development and tests 开发和测试用内存路由适配器
#[derive(Debug, Default)]
pub struct MemoryPresenceAdapter {
    // Connection-user-to-session route index 连接体系用户到会话路由的索引
    routes: RwLock<HashMap<PresenceKey, HashMap<SessionId, MemoryRoute>>>,
    // Node leases keyed by node id 按节点标识存储的节点租约
    node_leases: RwLock<HashMap<NodeId, MemoryNodeLease>>,
}

// Stored route plus expiration metadata 已存路由及其过期元数据
#[derive(Debug, Clone)]
struct MemoryRoute {
    // Stored routing value 已存储的路由值
    route: Route,
    // Expiration instant 过期时刻
    expires_at: Instant,
    // Node lease owner captured at registration 注册时记录的节点租约持有者
    instance_id: Option<String>,
}

// Stored node lease plus expiration metadata 已存节点租约及其过期元数据
#[derive(Debug, Clone)]
struct MemoryNodeLease {
    // Runtime instance that owns the lease 持有租约的运行实例
    instance_id: String,
    // Expiration instant 过期时刻
    expires_at: Instant,
}

// Presence lookup key 在线状态查询键
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct PresenceKey {
    // Connection system identifier 连接体系标识
    connection_type: ConnectionType,
    // Routed user identifier 被路由的用户标识
    user_id: UserId,
}

impl MemoryPresenceAdapter {
    // Create an empty in-memory adapter 创建空的内存适配器
    pub fn new() -> Self {
        Self::default()
    }
}

// Validate before displacing routes or changing a lease 替换路由或变更租约前校验过期时间
fn checked_expiry(now: Instant, ttl: Duration) -> Result<Instant> {
    now.checked_add(ttl)
        .ok_or_else(|| RustWingError::InvalidConfig("presence TTL exceeds clock range".into()))
}

#[async_trait]
impl PresenceStoreAdapter for MemoryPresenceAdapter {
    // Insert or replace a user route 插入或替换用户路由
    async fn register(&self, route: Route, ttl: Duration) -> Result<()> {
        // Acquire exclusive access before changing routes 修改路由前获取独占访问
        let mut routes = self
            .routes
            .write()
            .map_err(|_| RustWingError::Cluster("presence adapter lock poisoned".into()))?;
        let now = Instant::now();
        let expires_at = checked_expiry(now, ttl)?;
        let instance_id = self.live_node_instances(now)?.get(&route.node_id).cloned();
        // Keep one route entry for each live session 为每个活跃会话保留一条路由
        let key = PresenceKey::from_route(&route);
        routes.entry(key).or_default().insert(
            route.session_id.clone(),
            MemoryRoute {
                route,
                expires_at,
                instance_id,
            },
        );
        Ok(())
    }

    // Claim one route and remove policy-conflicting owners atomically 原子注册路由并移除与策略冲突的所有者
    async fn claim(
        &self,
        route: Route,
        policy: ConnectionPolicy,
        ttl: Duration,
    ) -> Result<RouteClaim> {
        self.claim_route(route, policy, ttl, None)
    }

    async fn claim_for_instance(
        &self,
        route: Route,
        policy: ConnectionPolicy,
        ttl: Duration,
        instance_id: &str,
    ) -> Result<RouteClaim> {
        self.claim_route(route, policy, ttl, Some(instance_id))
    }

    // Remove one exact connection-user-session route 删除指定连接体系用户会话路由
    async fn remove(
        &self,
        connection_type: &ConnectionType,
        user_id: &UserId,
        session_id: &SessionId,
    ) -> Result<()> {
        // Acquire exclusive access before changing routes 修改路由前获取独占访问
        let mut routes = self
            .routes
            .write()
            .map_err(|_| RustWingError::Cluster("presence adapter lock poisoned".into()))?;
        // Remove the exact session route 删除精确匹配的会话路由
        let key = PresenceKey::new(connection_type.clone(), user_id.clone());
        if let Some(entries) = routes.get_mut(&key) {
            entries.remove(session_id);
        }
        // Drop empty user buckets 清理空的用户路由桶
        if routes.get(&key).is_some_and(HashMap::is_empty) {
            routes.remove(&key);
        }
        Ok(())
    }

    // Extend one exact connection-user-session route 延长指定连接体系用户会话路由
    async fn touch(
        &self,
        connection_type: &ConnectionType,
        user_id: &UserId,
        session_id: &SessionId,
        ttl: Duration,
    ) -> Result<RouteRefresh> {
        self.touch_route(connection_type, user_id, session_id, ttl, None)
    }

    async fn touch_for_instance(
        &self,
        connection_type: &ConnectionType,
        user_id: &UserId,
        session_id: &SessionId,
        ttl: Duration,
        instance_id: &str,
    ) -> Result<RouteRefresh> {
        self.touch_route(connection_type, user_id, session_id, ttl, Some(instance_id))
    }

    // Read current non-expired routes 读取当前未过期路由
    async fn locate(
        &self,
        connection_type: &ConnectionType,
        user_id: &UserId,
    ) -> Result<Vec<Route>> {
        // Acquire exclusive access because expired routes may be removed 查询时可能清理过期路由
        let mut routes = self
            .routes
            .write()
            .map_err(|_| RustWingError::Cluster("presence adapter lock poisoned".into()))?;
        // Return no routes when the user is unknown 用户没有路由时直接返回空结果
        let key = PresenceKey::new(connection_type.clone(), user_id.clone());
        let Some(entries) = routes.get_mut(&key) else {
            return Ok(Vec::new());
        };
        // Remove stale entries before returning live routes 返回前先移除过期条目
        let now = Instant::now();
        let live_nodes = self.live_node_instances(now)?;
        entries.retain(|_, entry| entry.expires_at > now);
        // Drop empty user buckets after cleanup 清理后移除空的用户路由桶
        if entries.is_empty() {
            routes.remove(&key);
            return Ok(Vec::new());
        }
        // Clone routes owned by live nodes for the caller 为调用方复制活跃节点拥有的路由
        Ok(entries
            .values()
            .filter(|entry| entry.is_live(&live_nodes))
            .map(|entry| entry.route.clone())
            .collect())
    }

    // Locate one current route by session id 按会话标识查询当前路由
    async fn locate_session(&self, session_id: &SessionId) -> Result<Option<Route>> {
        // Acquire exclusive access because expired routes may be removed 查询时可能清理过期路由
        let mut routes = self
            .routes
            .write()
            .map_err(|_| RustWingError::Cluster("presence adapter lock poisoned".into()))?;
        let now = Instant::now();
        let live_nodes = self.live_node_instances(now)?;
        let keys = routes.keys().cloned().collect::<Vec<_>>();
        for key in keys {
            let Some(entries) = routes.get_mut(&key) else {
                continue;
            };
            entries.retain(|_, entry| entry.expires_at > now);
            if let Some(entry) = entries.get(session_id) {
                if entry.is_live(&live_nodes) {
                    return Ok(Some(entry.route.clone()));
                }
                return Ok(None);
            }
            if entries.is_empty() {
                routes.remove(&key);
            }
        }
        Ok(None)
    }

    // List live routes in one connection system 列出某个连接体系中的活跃路由
    async fn list_routes(&self, connection_type: &ConnectionType) -> Result<Vec<Route>> {
        // Acquire exclusive access because expired routes may be removed 查询时可能清理过期路由
        let mut routes = self
            .routes
            .write()
            .map_err(|_| RustWingError::Cluster("presence adapter lock poisoned".into()))?;
        let now = Instant::now();
        let live_nodes = self.live_node_instances(now)?;
        let keys = routes.keys().cloned().collect::<Vec<_>>();
        let mut found = Vec::new();
        for key in keys {
            if &key.connection_type != connection_type {
                continue;
            }
            let Some(entries) = routes.get_mut(&key) else {
                continue;
            };
            entries.retain(|_, entry| entry.expires_at > now);
            for entry in entries.values() {
                if entry.is_live(&live_nodes) {
                    found.push(entry.route.clone());
                }
            }
            if entries.is_empty() {
                routes.remove(&key);
            }
        }
        Ok(found)
    }

    // List all live routes across connection systems 列出全部连接体系中的活跃路由
    async fn list_all_routes(&self) -> Result<Vec<Route>> {
        // Acquire exclusive access because expired routes may be removed 查询时可能清理过期路由
        let mut routes = self
            .routes
            .write()
            .map_err(|_| RustWingError::Cluster("presence adapter lock poisoned".into()))?;
        let now = Instant::now();
        let live_nodes = self.live_node_instances(now)?;
        let keys = routes.keys().cloned().collect::<Vec<_>>();
        let mut found = Vec::new();
        for key in keys {
            let Some(entries) = routes.get_mut(&key) else {
                continue;
            };
            entries.retain(|_, entry| entry.expires_at > now);
            for entry in entries.values() {
                if entry.is_live(&live_nodes) {
                    found.push(entry.route.clone());
                }
            }
            if entries.is_empty() {
                routes.remove(&key);
            }
        }
        Ok(found)
    }

    // List nodes that still own live routes 列出仍拥有活跃路由的节点
    async fn list_nodes(&self) -> Result<Vec<NodeId>> {
        // Acquire exclusive access because expired routes may be removed 查询时可能清理过期路由
        let mut routes = self
            .routes
            .write()
            .map_err(|_| RustWingError::Cluster("presence adapter lock poisoned".into()))?;
        let now = Instant::now();
        let live_nodes = self.live_node_instances(now)?;
        let keys = routes.keys().cloned().collect::<Vec<_>>();
        let mut nodes = Vec::new();
        for key in keys {
            let Some(entries) = routes.get_mut(&key) else {
                continue;
            };
            entries.retain(|_, entry| entry.expires_at > now);
            for entry in entries.values() {
                if entry.is_live(&live_nodes) && !nodes.contains(&entry.route.node_id) {
                    nodes.push(entry.route.node_id.clone());
                }
            }
            if entries.is_empty() {
                routes.remove(&key);
            }
        }
        Ok(nodes)
    }

    // Check the lease and the route's recorded owner in one snapshot 在同一快照中核对节点租约与路由归属
    async fn live_session_ids_for_instance(
        &self,
        node: &NodeId,
        instance_id: &str,
        candidates: &HashSet<SessionId>,
    ) -> Result<HashSet<SessionId>> {
        let routes = self
            .routes
            .read()
            .map_err(|_| RustWingError::Cluster("presence adapter lock poisoned".into()))?;
        let now = Instant::now();
        if self.live_node_instances(now)?.get(node).map(String::as_str) != Some(instance_id) {
            return Err(RustWingError::Cluster(
                "node lease is not owned by this instance".into(),
            ));
        }
        Ok(routes
            .values()
            .flat_map(|entries| entries.values())
            .filter(|entry| {
                entry.expires_at > now
                    && &entry.route.node_id == node
                    && entry.instance_id.as_deref() == Some(instance_id)
                    && candidates.contains(&entry.route.session_id)
            })
            .map(|entry| entry.route.session_id.clone())
            .collect())
    }

    // Register or refresh a node lease 注册或刷新节点租约
    async fn register_node(
        &self,
        node_id: &NodeId,
        instance_id: &str,
        ttl: Duration,
    ) -> Result<NodeLease> {
        let mut node_leases = self
            .node_leases
            .write()
            .map_err(|_| RustWingError::Cluster("presence node lease lock poisoned".into()))?;
        let now = Instant::now();
        let expires_at = checked_expiry(now, ttl)?;
        if let Some(lease) = node_leases.get_mut(node_id) {
            if lease.expires_at > now && lease.instance_id != instance_id {
                return Ok(NodeLease::Conflict);
            }
            lease.instance_id = instance_id.to_owned();
            lease.expires_at = expires_at;
            return Ok(NodeLease::Refreshed);
        }
        node_leases.insert(
            node_id.clone(),
            MemoryNodeLease {
                instance_id: instance_id.to_owned(),
                expires_at,
            },
        );
        Ok(NodeLease::Acquired)
    }

    // Remove a node lease when this instance still owns it 当前实例仍持有时删除节点租约
    async fn unregister_node(&self, node_id: &NodeId, instance_id: &str) -> Result<()> {
        let mut node_leases = self
            .node_leases
            .write()
            .map_err(|_| RustWingError::Cluster("presence node lease lock poisoned".into()))?;
        let should_remove = node_leases
            .get(node_id)
            .is_some_and(|lease| lease.instance_id == instance_id);
        if should_remove {
            node_leases.remove(node_id);
        }
        Ok(())
    }
}

impl PresenceKey {
    // Build a presence key from explicit parts 通过显式字段构建在线状态键
    fn new(connection_type: ConnectionType, user_id: UserId) -> Self {
        Self {
            connection_type,
            user_id,
        }
    }

    // Build a presence key from a route 通过路由构建在线状态键
    fn from_route(route: &Route) -> Self {
        Self::new(route.connection_type.clone(), route.user_id.clone())
    }
}

impl MemoryPresenceAdapter {
    // Snapshot live node lease owners 获取活跃节点租约持有者快照
    fn live_node_instances(&self, now: Instant) -> Result<HashMap<NodeId, String>> {
        let mut node_leases = self
            .node_leases
            .write()
            .map_err(|_| RustWingError::Cluster("presence node lease lock poisoned".into()))?;
        node_leases.retain(|_, lease| lease.expires_at > now);
        Ok(node_leases
            .iter()
            .map(|(node, lease)| (node.clone(), lease.instance_id.clone()))
            .collect())
    }
}

impl MemoryPresenceAdapter {
    // Pin the route to the lease observed during arbitration 将路由绑定到仲裁时观察到的租约
    fn claim_route(
        &self,
        route: Route,
        policy: ConnectionPolicy,
        ttl: Duration,
        expected_instance: Option<&str>,
    ) -> Result<RouteClaim> {
        let now = Instant::now();
        let expires_at = checked_expiry(now, ttl)?;
        let mut routes = self
            .routes
            .write()
            .map_err(|_| RustWingError::Cluster("presence adapter lock poisoned".into()))?;
        let live_nodes = self.live_node_instances(now)?;
        let instance_id = live_nodes.get(&route.node_id).cloned();
        if expected_instance.is_some_and(|expected| instance_id.as_deref() != Some(expected)) {
            return Err(RustWingError::Cluster(
                "node lease is not owned by this instance".into(),
            ));
        }
        let key = PresenceKey::from_route(&route);
        let entries = routes.entry(key).or_default();
        entries.retain(|_, entry| entry.expires_at > now && entry.is_live(&live_nodes));
        let displaced_ids = entries
            .iter()
            .filter_map(|(session_id, entry)| {
                if session_id == &route.session_id {
                    return None;
                }
                let displaced = match policy {
                    ConnectionPolicy::UniqueUser => true,
                    ConnectionPolicy::UniqueClient => entry.route.client_id == route.client_id,
                    ConnectionPolicy::MultiSession => false,
                };
                displaced.then(|| session_id.clone())
            })
            .collect::<Vec<_>>();
        let displaced = displaced_ids
            .into_iter()
            .filter_map(|session_id| entries.remove(&session_id).map(|entry| entry.route))
            .collect();
        entries.insert(
            route.session_id.clone(),
            MemoryRoute {
                route,
                expires_at,
                instance_id,
            },
        );
        Ok(RouteClaim { displaced })
    }
}

impl MemoryPresenceAdapter {
    // Reject refresh after the node id changes runtime owners 节点标识更换运行实例后拒绝续期
    fn touch_route(
        &self,
        connection_type: &ConnectionType,
        user_id: &UserId,
        session_id: &SessionId,
        ttl: Duration,
        expected_instance: Option<&str>,
    ) -> Result<RouteRefresh> {
        let now = Instant::now();
        let expires_at = checked_expiry(now, ttl)?;
        // Acquire exclusive access before refreshing routes 刷新路由前获取独占访问
        let mut routes = self
            .routes
            .write()
            .map_err(|_| RustWingError::Cluster("presence adapter lock poisoned".into()))?;
        let live_nodes = self.live_node_instances(now)?;
        // Refresh only the matching live route 只刷新匹配的活跃路由
        let key = PresenceKey::new(connection_type.clone(), user_id.clone());
        let mut refreshed = false;
        if let Some(entries) = routes.get_mut(&key) {
            if let Some(entry) = entries.get_mut(session_id) {
                if expected_instance
                    .is_some_and(|expected| entry.instance_id.as_deref() != Some(expected))
                {
                    return Ok(RouteRefresh::Lost);
                }
                if entry.expires_at > now && entry.is_live(&live_nodes) {
                    entry.expires_at = expires_at;
                    refreshed = true;
                } else {
                    entries.remove(session_id);
                }
            }
        }
        if routes.get(&key).is_some_and(HashMap::is_empty) {
            routes.remove(&key);
        }
        Ok(if refreshed {
            RouteRefresh::Refreshed
        } else {
            RouteRefresh::Lost
        })
    }
}

impl MemoryRoute {
    fn is_live(&self, live_nodes: &HashMap<NodeId, String>) -> bool {
        self.instance_id
            .as_ref()
            .is_some_and(|owner| live_nodes.get(&self.route.node_id) == Some(owner))
    }
}
