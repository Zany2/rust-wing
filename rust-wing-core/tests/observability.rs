use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use rust_wing_core::{
    Cluster, ClusterEnvelope, MemoryPresenceStore, NodeId, NodePublisher, OutboundFrame,
    PresenceStore, Route, RustWing, RustWingConfig, RustWingError,
};
use tracing::{
    Event, Metadata, Subscriber,
    field::{Field, Visit},
    span::{Attributes, Id, Record},
};

#[derive(Clone, Default)]
struct Recorder(Arc<Mutex<Vec<BTreeMap<String, String>>>>);

struct Fields(BTreeMap<String, String>);
impl Visit for Fields {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0.insert(field.name().into(), format!("{value:?}"));
    }
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().into(), value.into());
    }
}

impl Subscriber for Recorder {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.target().starts_with("rust_wing_core")
    }
    fn new_span(&self, _span: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _span: &Id, _values: &Record<'_>) {}
    fn record_follows_from(&self, _span: &Id, _follows: &Id) {}
    fn enter(&self, _span: &Id) {}
    fn exit(&self, _span: &Id) {}
    fn event(&self, event: &Event<'_>) {
        let mut fields = Fields(BTreeMap::new());
        event.record(&mut fields);
        fields
            .0
            .insert("level".into(), event.metadata().level().to_string());
        self.0.lock().unwrap().push(fields.0);
    }
}

struct FailedPublisher;
#[async_trait]
impl NodePublisher for FailedPublisher {
    async fn publish(
        &self,
        _node: &NodeId,
        _envelope: ClusterEnvelope,
    ) -> rust_wing_core::Result<()> {
        Err(RustWingError::BackendUnavailable(
            "private-backend-uri".into(),
        ))
    }
}

// Application-selected subscribers receive structured categories without payloads or free-form errors 应用自选订阅器接收结构化类别，不接收负载或自由错误文本
#[test]
fn structured_events_preserve_context_without_business_text() {
    let recorder = Recorder::default();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    tracing::subscriber::with_default(recorder.clone(), || {
        runtime.block_on(async {
            let wing = RustWing::new(RustWingConfig::default().with_maintenance_enabled(false));
            let _accepted = wing
                .accept_client("private-user", "private-client")
                .await
                .unwrap();
            wing.disconnect_user("private-user", "private-close-reason")
                .await
                .unwrap();
            wing.start_draining();
            wing.start_draining();
            wing.shutdown().await.unwrap();

            let presence = MemoryPresenceStore::new();
            presence
                .register_node(&"remote".into(), "instance", Duration::from_secs(60))
                .await
                .unwrap();
            presence
                .register(
                    Route {
                        connection_type: Default::default(),
                        user_id: "private-user".into(),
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
                    .with_maintenance_enabled(false),
                Some(Cluster::new(presence, FailedPublisher)),
            )
            .await
            .unwrap();
            let report = wing
                .send_to_user("private-user", OutboundFrame::text("private-payload"))
                .await
                .unwrap();
            assert_eq!(report.remote_failures, 1);
            wing.shutdown().await.unwrap();
        })
    });
    let recorded = recorder.0.lock().unwrap();
    let find = |name| {
        recorded
            .iter()
            .find(|fields| fields.get("event").map(String::as_str) == Some(name))
            .unwrap()
    };
    assert!(find("session_connected").contains_key("session_id"));
    assert_eq!(find("session_disconnected")["cause"], "server_requested");
    assert_eq!(
        find("cluster_publish_failed")["error_kind"],
        "backend_unavailable"
    );
    assert_eq!(find("cluster_publish_failed")["level"], "WARN");
    assert!(find("cluster_publish_failed").contains_key("target_node_id"));
    assert!(find("cluster_publish_failed").contains_key("elapsed_ms"));
    assert!(find("presence_operation_completed").contains_key("operation"));
    assert_eq!(
        recorded
            .iter()
            .filter(|fields| fields.get("event").map(String::as_str) == Some("runtime_draining"))
            .count(),
        1
    );
    assert!(!format!("{recorded:?}").contains("private-"));
}
