use serde::{Deserialize, Serialize};

use crate::identity::{ClientId, ConnectionType, NodeId, RoomId, SessionId, UserId};
use crate::lifecycle::DisconnectCause;
use crate::protocol::{FrameKind, OutboundFrame};

// Cluster routing entry 集群路由条目
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Route {
    // Routed connection system identifier 被路由的连接体系标识
    pub connection_type: ConnectionType,
    // Routed user identifier 被路由的用户标识
    pub user_id: UserId,
    // Optional routed client identifier 可选路由客户端标识
    pub client_id: Option<ClientId>,
    // Active session identifier 活跃会话标识
    pub session_id: SessionId,
    // Owning node identifier 所属节点标识
    pub node_id: NodeId,
}

// Atomic route claim result 原子路由仲裁结果
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RouteClaim {
    // Routes displaced by the new owner 被新所有者替换的路由
    pub displaced: Vec<Route>,
}

// Exact route refresh result 精确路由续期结果
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteRefresh {
    // The caller still owns the route and refreshed it 调用方仍拥有路由且已完成续期
    Refreshed,
    // The route expired, disappeared, or changed owner 路由已过期、消失或更换所有者
    Lost,
}

// Cluster node lease registration result 集群节点租约注册结果
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeLease {
    // The node id lease was acquired 节点标识租约已获取
    Acquired,
    // The same runtime instance refreshed its lease 同一运行实例刷新了租约
    Refreshed,
    // Another runtime instance already owns this node id 另一个运行实例已占用该节点标识
    Conflict,
}

// Cross-node delivery target 跨节点投递目标
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ClusterTarget {
    // Target one user's sessions 定向到一个用户的会话
    User {
        // Target connection system identifier 目标连接体系标识
        connection_type: ConnectionType,
        // Target user identifier 目标用户标识
        user_id: UserId,
    },
    // Target one client slot for a user 定向到用户的一个客户端槽位
    Client {
        // Target connection system identifier 目标连接体系标识
        connection_type: ConnectionType,
        // Target user identifier 目标用户标识
        user_id: UserId,
        // Optional target client identifier 可选目标客户端标识
        client_id: Option<ClientId>,
    },
    // Target one exact session 定向到一条精确会话
    Session {
        // Target session identifier 目标会话标识
        session_id: SessionId,
    },
    // Target every session in one connection system 定向到一个连接体系的全部会话
    Broadcast {
        // Target connection system identifier 目标连接体系标识
        connection_type: ConnectionType,
    },
    // Target every session on the receiving node 定向到接收节点的全部会话
    BroadcastAll,
    // Resolve room membership only on the owning node 仅在会话所属节点解析房间成员
    Rooms {
        // Isolate names by connection system 按连接体系隔离房间名
        connection_type: ConnectionType,
        // Union of exact room names 精确房间名的并集
        rooms: Vec<RoomId>,
        // Skip only this session 仅排除该会话
        excluded: Option<SessionId>,
    },
}

// Cross-node frame envelope 跨节点帧信封
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterEnvelope {
    // Delivery target carried by the envelope 信封携带的投递目标
    pub target: ClusterTarget,
    // Outbound frame kind 出站帧类型
    pub frame_kind: FrameKind,
    // Original frame payload 原始帧负载
    pub payload: Vec<u8>,
    // Optional typed cause for a close frame 关闭帧携带的可选类型化原因
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disconnect_cause: Option<DisconnectCause>,
}

impl ClusterEnvelope {
    // Convert a user-targeted frame into a cluster envelope 将用户定向帧转换为集群信封
    pub fn new(connection_type: ConnectionType, user_id: UserId, frame: OutboundFrame) -> Self {
        Self {
            target: ClusterTarget::User {
                connection_type,
                user_id,
            },
            frame_kind: frame.kind,
            payload: frame.payload,
            disconnect_cause: None,
        }
    }

    // Convert a client-targeted frame into a cluster envelope 将客户端定向帧转换为集群信封
    pub fn new_for_client(
        connection_type: ConnectionType,
        user_id: UserId,
        client_id: Option<ClientId>,
        frame: OutboundFrame,
    ) -> Self {
        Self {
            target: ClusterTarget::Client {
                connection_type,
                user_id,
                client_id,
            },
            frame_kind: frame.kind,
            payload: frame.payload,
            disconnect_cause: None,
        }
    }

    // Convert a session-targeted frame into a cluster envelope 将会话定向帧转换为集群信封
    pub fn new_for_session(session_id: SessionId, frame: OutboundFrame) -> Self {
        Self {
            target: ClusterTarget::Session { session_id },
            frame_kind: frame.kind,
            payload: frame.payload,
            disconnect_cause: None,
        }
    }

    // Send one room union per destination node 每个目标节点只接收一份房间并集
    pub fn new_for_rooms(
        connection_type: ConnectionType,
        rooms: Vec<RoomId>,
        excluded: Option<SessionId>,
        frame: OutboundFrame,
    ) -> Self {
        Self {
            target: ClusterTarget::Rooms {
                connection_type,
                rooms,
                excluded,
            },
            frame_kind: frame.kind,
            payload: frame.payload,
            disconnect_cause: None,
        }
    }

    // Convert a connection-system broadcast into a cluster envelope 将连接体系广播转换为集群信封
    pub fn new_for_broadcast(connection_type: ConnectionType, frame: OutboundFrame) -> Self {
        Self {
            target: ClusterTarget::Broadcast { connection_type },
            frame_kind: frame.kind,
            payload: frame.payload,
            disconnect_cause: None,
        }
    }

    // Convert a global broadcast into a cluster envelope 将全局广播转换为集群信封
    pub fn new_for_broadcast_all(frame: OutboundFrame) -> Self {
        Self {
            target: ClusterTarget::BroadcastAll,
            frame_kind: frame.kind,
            payload: frame.payload,
            disconnect_cause: None,
        }
    }

    // Attach a typed cause to a close-frame envelope 为关闭帧信封附加类型化原因
    pub fn with_disconnect_cause(mut self, cause: DisconnectCause) -> Self {
        self.disconnect_cause = Some(cause);
        self
    }

    // Recover the original outbound frame 还原原始出站帧
    pub fn into_frame(self) -> OutboundFrame {
        OutboundFrame {
            kind: self.frame_kind,
            payload: self.payload,
        }
    }
}
