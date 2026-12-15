use std::future::Future;

use rust_wing_core::{Result, RustWing, RustWingError};

use crate::messaging::{ExternalMessageConsumerStats, process_external_message_payload_result};

// Confirm only when a target accepted the message and no remote publish failed 目标接受消息且没有已报告远端发布失败时才确认消费
pub(super) async fn process_external_record<F, C>(
    wing: &RustWing,
    stats: &ExternalMessageConsumerStats,
    payload: Option<&[u8]>,
    commit: F,
) -> Result<()>
where
    F: FnOnce() -> C,
    C: Future<Output = Result<()>>,
{
    let Some(payload) = payload else {
        stats.record_received();
        stats.record_decode_failed();
        return Err(RustWingError::Cluster(
            "kafka external message has no payload".into(),
        ));
    };
    let report = process_external_message_payload_result(wing, stats, payload).await?;
    if report.delivered() == 0 {
        return Err(RustWingError::Cluster(
            "no target accepted the kafka external message".into(),
        ));
    }
    if report.remote_failures != 0 {
        return Err(RustWingError::PartialDelivery {
            report,
            source: Box::new(RustWingError::Cluster(
                "kafka external message has remote publish failures".into(),
            )),
        });
    }
    commit().await
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use rust_wing_core::{OutboundFrame, RustWing, RustWingConfig, RustWingError};

    use crate::messaging::{ExternalMessage, ExternalMessageConsumerStats, ExternalMessageTarget};

    // Invalid, absent and undeliverable messages must never advance offsets 无效、缺失及无法投递的消息绝不能推进 offset
    #[tokio::test]
    async fn failed_records_do_not_commit() {
        let wing = RustWing::new(RustWingConfig::default().with_maintenance_enabled(false));
        let missing = serde_json::to_vec(&ExternalMessage::text(
            ExternalMessageTarget::user("missing"),
            "hello",
        ))
        .unwrap();
        for payload in [None, Some(b"invalid".as_slice()), Some(missing.as_slice())] {
            let committed = AtomicBool::new(false);
            let stats = ExternalMessageConsumerStats::default();
            assert!(
                super::process_external_record(&wing, &stats, payload, || async {
                    committed.store(true, Ordering::Relaxed);
                    Ok(())
                })
                .await
                .is_err()
            );
            assert!(!committed.load(Ordering::Relaxed));
            let snapshot = stats.snapshot();
            assert_eq!(snapshot.received, 1);
            assert_eq!(snapshot.delivered, 0);
            assert_eq!(snapshot.decode_failed + snapshot.deliver_failed, 1);
        }
        wing.shutdown().await.unwrap();
    }

    // The queue must contain the frame before the commit side effect begins 提交副作用开始前队列必须已有消息帧
    #[tokio::test]
    async fn commit_follows_delivery_and_preserves_commit_errors() {
        let wing = RustWing::new(RustWingConfig::default().with_maintenance_enabled(false));
        let mut accepted = wing.accept_user("alice").await.unwrap();
        let payload = serde_json::to_vec(&ExternalMessage::text(
            ExternalMessageTarget::user("alice"),
            "hello",
        ))
        .unwrap();
        for fail_commit in [false, true] {
            let stats = ExternalMessageConsumerStats::default();
            let result = super::process_external_record(&wing, &stats, Some(&payload), || async {
                assert_eq!(
                    accepted.outbound.try_recv().unwrap(),
                    OutboundFrame::text("hello")
                );
                if fail_commit {
                    Err(RustWingError::BackendUnavailable("kafka commit".into()))
                } else {
                    Ok(())
                }
            })
            .await;
            assert_eq!(result.is_err(), fail_commit);
            if fail_commit {
                assert!(matches!(result, Err(RustWingError::BackendUnavailable(_))));
            }
            assert_eq!(stats.snapshot().delivered, 1);
            assert!(accepted.outbound.try_recv().is_err());
        }
        wing.shutdown().await.unwrap();
    }

    // A partial publish must retain the record even though one local frame was accepted 部分发布即使已本地入队也必须保留原记录
    #[tokio::test]
    async fn partial_delivery_does_not_commit() {
        use rust_wing_core::{
            Cluster, ClusterEnvelope, ConnectionPolicy, MemoryPresenceStore, NodeId, NodePublisher,
            PresenceStore, Route,
        };
        use std::time::Duration;

        struct FailedPublisher;
        #[async_trait::async_trait]
        impl NodePublisher for FailedPublisher {
            async fn publish(
                &self,
                _node: &NodeId,
                _envelope: ClusterEnvelope,
            ) -> rust_wing_core::Result<()> {
                Err(RustWingError::BackendUnavailable("test publisher".into()))
            }
        }
        let presence = MemoryPresenceStore::new();
        presence
            .register_node(&"remote".into(), "remote-instance", Duration::from_secs(60))
            .await
            .unwrap();
        presence
            .register(
                Route {
                    connection_type: Default::default(),
                    user_id: "alice".into(),
                    client_id: None,
                    session_id: "remote-session".into(),
                    node_id: "remote".into(),
                },
                Duration::from_secs(60),
            )
            .await
            .unwrap();
        let wing = RustWing::with_cluster_checked(
            RustWingConfig::default()
                .with_cluster_enabled(true)
                .with_maintenance_enabled(false)
                .with_default_connection_policy(ConnectionPolicy::MultiSession),
            Some(Cluster::new(presence, FailedPublisher)),
        )
        .await
        .unwrap();
        let mut accepted = wing.accept_user("alice").await.unwrap();
        let payload = serde_json::to_vec(&ExternalMessage::text(
            ExternalMessageTarget::user("alice"),
            "hello",
        ))
        .unwrap();
        let stats = ExternalMessageConsumerStats::default();
        let committed = AtomicBool::new(false);
        let result = super::process_external_record(&wing, &stats, Some(&payload), || async {
            committed.store(true, Ordering::Relaxed);
            Ok(())
        })
        .await;
        let RustWingError::PartialDelivery { report, .. } = result.unwrap_err() else {
            panic!("expected partial delivery");
        };
        assert_eq!(report.local_sessions, 1);
        assert_eq!(report.remote_failures, 1);
        assert!(!committed.load(Ordering::Relaxed));
        assert_eq!(stats.snapshot().deliver_failed, 1);
        assert_eq!(stats.snapshot().delivered, 0);
        assert_eq!(accepted.outbound.try_recv().unwrap().payload, b"hello");
        wing.shutdown().await.unwrap();
    }
}
