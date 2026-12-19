use std::collections::HashSet;
use std::time::Duration;

use rust_wing_core::{
    AcceptedSession, Cluster, ConnectionPolicy, MemoryPresenceStore, OutboundFrame, RuntimeStatus,
    RustWing, RustWingConfig, cluster::NoopPublisher,
};
use tokio::task::JoinSet;

// Dropping the last application handle must release every queue sender 最后一个应用句柄释放后不应再有队列发送端
fn assert_released(accepted: AcceptedSession) {
    assert!(accepted.session.is_closed());
    drop(accepted.session);
    assert!(accepted.outbound.is_closed());
}

async fn assert_drained(wing: &RustWing) {
    let stats = wing.detailed_stats_snapshot().await.unwrap();
    assert_eq!(stats.local_connections, 0);
    assert_eq!(stats.local_users, 0);
    assert_eq!(stats.active_transports, 0);
    assert_eq!(stats.pending_presence_cleanup, 0);
    assert_eq!(stats.cluster_routes, 0);
}

// Exercise bounded backpressure across a batch, without treating timing as a benchmark 批量验证有界背压，不将耗时作为性能基准
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_sessions_isolate_slow_consumers() {
    tokio::time::timeout(Duration::from_secs(10), async {
        const SESSIONS: usize = 512;
        let wing = RustWing::with_cluster_checked(
            RustWingConfig::default()
                .with_cluster_enabled(true)
                .with_maintenance_enabled(false)
                .with_write_queue_capacity(1)
                .with_default_connection_policy(ConnectionPolicy::MultiSession),
            Some(Cluster::new(MemoryPresenceStore::new(), NoopPublisher)),
        )
        .await
        .unwrap();
        let mut admissions = JoinSet::new();
        for index in 0..SESSIONS {
            let wing = wing.clone();
            admissions
                .spawn(async move { wing.accept_user(format!("user-{index}")).await.unwrap() });
        }
        let mut sessions = Vec::with_capacity(SESSIONS);
        while let Some(accepted) = admissions.join_next().await {
            sessions.push(accepted.unwrap());
        }
        let first = OutboundFrame::text("first");
        assert_eq!(
            wing.broadcast_all(first.clone())
                .await
                .unwrap()
                .local_sessions,
            SESSIONS
        );
        for accepted in sessions.iter_mut().step_by(2) {
            assert_eq!(accepted.outbound.try_recv().unwrap(), first);
        }
        let second = OutboundFrame::text("second");
        assert_eq!(
            wing.broadcast_all(second.clone())
                .await
                .unwrap()
                .local_sessions,
            SESSIONS / 2
        );
        for (index, accepted) in sessions.iter_mut().enumerate() {
            if index % 2 == 0 {
                assert!(!accepted.session.is_closed());
                assert_eq!(accepted.outbound.try_recv().unwrap(), second);
            } else {
                assert!(accepted.session.is_closed());
                assert!(wing.get_session(accepted.session.id()).unwrap().is_none());
            }
        }
        assert_eq!(wing.connection_count().unwrap(), SESSIONS / 2);
        assert_eq!(
            wing.list_all_cluster_routes().await.unwrap().len(),
            SESSIONS / 2
        );
        assert_eq!(
            wing.stats_snapshot()
                .unwrap()
                .outbound_queue_full_disconnects_total,
            (SESSIONS / 2) as u64
        );
        assert_eq!(wing.pending_presence_cleanup_count(), 0);
        assert_eq!(wing.shutdown().await.unwrap(), SESSIONS / 2);
        for accepted in sessions {
            assert_released(accepted);
        }
        assert_drained(&wing).await;
    })
    .await
    .unwrap();
}

// Concurrent reconnects must leave only the newest route for each client 并发重连后每个客户端应仅保留最新路由
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reconnect_storm_releases_displaced_sessions() {
    tokio::time::timeout(Duration::from_secs(30), async {
        const USERS: usize = 64;
        let wing = RustWing::with_cluster_checked(
            RustWingConfig::default().with_cluster_enabled(true),
            Some(Cluster::new(MemoryPresenceStore::new(), NoopPublisher)),
        )
        .await
        .unwrap();
        let mut current = Vec::new();
        for round in 0..16 {
            let mut admissions = JoinSet::new();
            for index in 0..2 * USERS {
                let wing = wing.clone();
                admissions.spawn(async move {
                    wing.accept_client(format!("user-{}", index % USERS), "phone")
                        .await
                        .unwrap()
                });
            }
            while let Some(result) = admissions.join_next().await {
                current.push(result.unwrap());
            }
            let mut live = Vec::new();
            for accepted in current {
                if accepted.session.is_closed() {
                    assert_released(accepted);
                } else {
                    live.push(accepted);
                }
            }
            current = live;
            assert_eq!(current.len(), USERS);
            let mut routes: HashSet<_> = wing
                .list_all_cluster_routes()
                .await
                .unwrap()
                .into_iter()
                .map(|route| route.session_id)
                .collect();
            let frame = OutboundFrame::text(format!("round-{round}"));
            assert_eq!(
                wing.broadcast_all(frame.clone())
                    .await
                    .unwrap()
                    .local_sessions,
                USERS
            );
            for peer in &mut current {
                assert!(routes.remove(peer.session.id()));
                assert_eq!(peer.outbound.try_recv().unwrap(), frame);
            }
            assert!(routes.is_empty());
            assert_eq!(wing.stats_snapshot().unwrap().local_users, USERS);
            assert_eq!(wing.pending_presence_cleanup_count(), 0);
        }
        assert_eq!(wing.shutdown().await.unwrap(), USERS);
        for peer in current {
            assert_released(peer);
        }
        assert_drained(&wing).await;
    })
    .await
    .unwrap();
}

// Keep half the sessions across multiple route lifetimes and replace the rest every five seconds 一半会话跨越多个路由周期，另一半每五秒重建
#[tokio::test]
#[ignore = "five-minute sustained workload"]
async fn sustained_delivery_and_session_turnover() {
    let wing = RustWing::with_cluster_checked(
        RustWingConfig::default().with_cluster_enabled(true),
        Some(Cluster::new(MemoryPresenceStore::new(), NoopPublisher)),
    )
    .await
    .unwrap();
    let mut peers = Vec::new();
    for index in 0..128 {
        peers.push(wing.accept_user(format!("user-{index}")).await.unwrap());
    }
    for round in 0..60 {
        tokio::time::sleep(Duration::from_secs(5)).await;
        let frame = OutboundFrame::text(format!("tick-{round}"));
        assert_eq!(
            wing.broadcast_all(frame.clone())
                .await
                .unwrap()
                .local_sessions,
            128
        );
        for (index, peer) in peers.iter_mut().enumerate() {
            assert_eq!(peer.outbound.try_recv().unwrap(), frame);
            if index < 64 {
                wing.touch(&peer.session).await.unwrap();
                assert!(!peer.session.is_closed());
            } else {
                wing.unregister(&peer.session).await.unwrap();
                let next = wing.accept_user(format!("user-{index}")).await.unwrap();
                assert_released(std::mem::replace(peer, next));
            }
        }
        let stats = wing.detailed_stats_snapshot().await.unwrap();
        assert_eq!(stats.local_connections, 128);
        assert_eq!(stats.cluster_routes, 128);
        assert_eq!(stats.pending_presence_cleanup, 0);
        assert_eq!(stats.maintenance_errors_total, 0);
    }
    for peer in peers {
        wing.unregister(&peer.session).await.unwrap();
        assert_released(peer);
    }
    assert_drained(&wing).await;
    wing.shutdown().await.unwrap();
}

// Batch shutdown drains physical tasks and their late route cleanup 批量关闭会等待实际任务及其后续路由清理
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn batch_shutdown_drains_transports_and_routes() {
    tokio::time::timeout(Duration::from_secs(10), async {
        const SESSIONS: usize = 256;
        let wing = RustWing::with_cluster_checked(
            RustWingConfig::default()
                .with_cluster_enabled(true)
                .with_maintenance_enabled(false),
            Some(Cluster::new(MemoryPresenceStore::new(), NoopPublisher)),
        )
        .await
        .unwrap();
        let mut transports = Vec::with_capacity(SESSIONS);
        for index in 0..SESSIONS {
            let accepted = wing.accept_user(format!("user-{index}")).await.unwrap();
            let session = accepted.session.clone();
            let mut closed = session.subscribe_close();
            transports.push(
                wing.spawn_session_transport(&session, async move {
                    // Keep the socket queue alive until its close signal arrives 保留 socket 队列直到收到关闭信号
                    let _outbound = accepted.outbound;
                    if closed.borrow().is_none() {
                        let _ = closed.changed().await;
                    }
                })
                .unwrap(),
            );
        }
        assert_eq!(wing.stats_snapshot().unwrap().active_transports, SESSIONS);
        assert_eq!(
            wing.shutdown_with_timeout(Duration::from_secs(5))
                .await
                .unwrap(),
            SESSIONS
        );
        for task in transports {
            task.await.unwrap();
        }
        assert_eq!(wing.runtime_status(), RuntimeStatus::Stopped);
        assert_eq!(wing.connection_count().unwrap(), 0);
        assert_eq!(wing.stats_snapshot().unwrap().active_transports, 0);
        assert_eq!(wing.pending_presence_cleanup_count(), 0);
        assert!(wing.list_all_cluster_routes().await.unwrap().is_empty());
    })
    .await
    .unwrap();
}
