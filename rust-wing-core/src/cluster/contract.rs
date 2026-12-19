use std::collections::HashSet;
use std::time::Duration;

use async_trait::async_trait;

use crate::config::ConnectionPolicy;
use crate::error::Result;
use crate::identity::{ConnectionType, NodeId, SessionId, UserId};

use super::{ClusterEnvelope, NodeLease, Route, RouteClaim, RouteRefresh};

// Presence persistence contract 在线状态持久化契约
#[async_trait]
pub trait PresenceStore: Send + Sync {
    // Register a route with its lifetime 注册带有效期的路由
    async fn register(&self, route: Route, ttl: Duration) -> Result<()>;

    // Atomically claim a route according to the connection policy 按连接策略原子仲裁并注册路由
    // Writes that outlive cancellation must precede subsequent exact-session removal 取消后继续执行的写入必须先于后续精确会话删除完成
    async fn claim(
        &self,
        route: Route,
        policy: ConnectionPolicy,
        ttl: Duration,
    ) -> Result<RouteClaim>;

    // Claim only while the runtime owns the node lease; custom stores should override the compatibility fallback 仅在运行实例持有节点租约时仲裁；自定义存储应覆盖兼容回退实现
    async fn claim_for_instance(
        &self,
        route: Route,
        policy: ConnectionPolicy,
        ttl: Duration,
        _instance_id: &str,
    ) -> Result<RouteClaim> {
        self.claim(route, policy, ttl).await
    }

    // Refresh only the original runtime's route; custom stores should override the compatibility fallback 仅续期原运行实例的路由；自定义存储应覆盖兼容回退实现
    async fn touch_for_instance(
        &self,
        connection_type: &ConnectionType,
        user_id: &UserId,
        session_id: &SessionId,
        ttl: Duration,
        _instance_id: &str,
    ) -> Result<RouteRefresh> {
        self.touch(connection_type, user_id, session_id, ttl).await
    }

    // Remove one exact route 删除一条精确路由
    async fn remove(
        &self,
        connection_type: &ConnectionType,
        user_id: &UserId,
        session_id: &SessionId,
    ) -> Result<()>;

    // Refresh one exact route 刷新一条精确路由
    // Never recreate removed routes, including after cancellation 绝不重建已删除路由，包括取消之后
    async fn touch(
        &self,
        connection_type: &ConnectionType,
        user_id: &UserId,
        session_id: &SessionId,
        ttl: Duration,
    ) -> Result<RouteRefresh>;

    // Locate every current route for a user 查询用户当前全部路由
    async fn locate(
        &self,
        connection_type: &ConnectionType,
        user_id: &UserId,
    ) -> Result<Vec<Route>>;

    // Locate one exact session route 查询一条精确会话路由
    async fn locate_session(&self, session_id: &SessionId) -> Result<Option<Route>>;

    // List live routes in one connection system 列出某个连接体系中的活跃路由
    async fn list_routes(&self, connection_type: &ConnectionType) -> Result<Vec<Route>>;

    // List all live routes across connection systems 列出全部连接体系中的活跃路由
    async fn list_all_routes(&self) -> Result<Vec<Route>>;

    // List nodes that currently own live routes 列出当前拥有活跃路由的节点
    async fn list_nodes(&self) -> Result<Vec<NodeId>>;

    // Check ownership without renewing routes. Custom stores can batch exact reads 只读核对归属，不续期路由。自定义存储可批量精确查询
    async fn live_session_ids_for_instance(
        &self,
        node: &NodeId,
        _instance_id: &str,
        candidates: &HashSet<SessionId>,
    ) -> Result<HashSet<SessionId>> {
        Ok(self
            .list_all_routes()
            .await?
            .into_iter()
            .filter(|route| &route.node_id == node && candidates.contains(&route.session_id))
            .map(|route| route.session_id)
            .collect())
    }

    // Return distinct route-owning nodes for broadcast; backends can avoid loading full routes 返回广播使用的去重路由节点；后端可避免加载完整路由列表
    async fn broadcast_nodes(
        &self,
        connection_type: Option<&ConnectionType>,
    ) -> Result<Vec<NodeId>> {
        let routes = match connection_type {
            Some(connection_type) => self.list_routes(connection_type).await?,
            None => self.list_all_routes().await?,
        };
        Ok(routes
            .into_iter()
            .map(|route| route.node_id)
            .collect::<std::collections::HashSet<_>>()
            .into_iter()
            .collect())
    }

    // Register or refresh the current node lease 注册或刷新当前节点租约
    // Writes that outlive cancellation must precede owner-matched unregistration 取消后继续执行的写入必须先于归属匹配的注销完成
    async fn register_node(
        &self,
        node_id: &NodeId,
        instance_id: &str,
        ttl: Duration,
    ) -> Result<NodeLease>;

    // Remove the current node lease when it is still owned by the instance 当前实例仍持有时删除节点租约
    async fn unregister_node(&self, node_id: &NodeId, instance_id: &str) -> Result<()>;
}

// Node-to-node publish contract 节点间发布契约
#[async_trait]
pub trait NodePublisher: Send + Sync {
    // Publish one envelope to a target node 向目标节点发布一个信封
    async fn publish(&self, node_id: &NodeId, envelope: ClusterEnvelope) -> Result<()>;
}

// Cluster integration dependencies 集群集成依赖
pub struct Cluster {
    // Route storage implementation 路由存储实现
    pub presence: Box<dyn PresenceStore>,
    // Remote node publisher 远端节点发布器
    pub publisher: Box<dyn NodePublisher>,
}

impl Cluster {
    // Compose cluster dependencies 组合集群依赖
    pub fn new(
        presence: impl PresenceStore + 'static,
        publisher: impl NodePublisher + 'static,
    ) -> Self {
        Self {
            presence: Box::new(presence),
            publisher: Box::new(publisher),
        }
    }
}
