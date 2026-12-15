use std::{error::Error, net::SocketAddr};

use async_trait::async_trait;
use axum::{
    Router,
    extract::{
        Query, State,
        ws::{Message, WebSocketUpgrade},
    },
    response::Response,
    routing::get,
};
use futures_util::StreamExt;
use rust_wing_axum::{AxumMessageContext, AxumMessageHandler, upgrade_with_handler};
use rust_wing_core::{Identity, OutboundFrame, RustWing, RustWingConfig};
use serde::{Deserialize, Serialize};

#[path = "capacity/client.rs"]
mod client;
#[path = "capacity/report.rs"]
mod report;

type BenchResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

// Benchmark-only application protocol; replies are the exact payload 压测专用业务协议，响应为精确的原始负载
#[derive(Serialize, Deserialize)]
#[serde(tag = "op", content = "payload", rename_all = "snake_case")]
enum Operation {
    Echo(String),
    Broadcast(String),
}

struct Handler;

#[async_trait]
impl AxumMessageHandler for Handler {
    async fn handle_text(
        &self,
        context: AxumMessageContext,
        text: String,
    ) -> rust_wing_core::Result<()> {
        match serde_json::from_str::<Operation>(&text)? {
            Operation::Echo(payload) => context.session.enqueue(OutboundFrame::text(payload)),
            Operation::Broadcast(payload) => {
                context
                    .wing
                    .broadcast_all(OutboundFrame::text(payload))
                    .await?;
                Ok(())
            }
        }
    }
}

#[derive(Deserialize)]
struct ClientQuery {
    client: usize,
}

async fn websocket(
    ws: WebSocketUpgrade,
    Query(client): Query<ClientQuery>,
    State(wing): State<RustWing>,
) -> Response {
    // Demo identity only; this listener must be isolated from production 仅用于演示的身份，此监听服务必须与生产隔离
    upgrade_with_handler(
        ws,
        wing,
        Identity::default_connection(format!("load-{}", client.client)),
        Handler,
    )
}

// Keep measurement traffic outside managed sessions so it does not consume a connection slot 将测量流量放在托管会话之外，避免占用被测连接名额
async fn metrics(ws: WebSocketUpgrade, State(wing): State<RustWing>) -> Response {
    ws.max_message_size(1024).on_upgrade(move |mut socket| async move {
        while let Some(Ok(Message::Text(request))) = socket.next().await {
            if request != "snapshot" { break; }
            let resources = match tokio::task::spawn_blocking(report::process_resources).await {
                Ok(result) => result,
                Err(error) => Err(error.to_string()),
            };
            let stats = match wing.stats_snapshot().and_then(|stats| Ok(serde_json::to_value(stats)?)) {
                Ok(stats) => stats,
                Err(_) => break,
            };
            let (resources, resource_error) = match resources {
                Ok(resources) => (Some(resources), None),
                Err(error) => (None, Some(error)),
            };
            let sample = report::Snapshot {
                process_id: std::process::id(),
                os: std::env::consts::OS.into(),
                arch: std::env::consts::ARCH.into(),
                build_profile: if cfg!(debug_assertions) { "debug" } else { "release" }.into(),
                crate_version: env!("CARGO_PKG_VERSION").into(),
                logical_cpus: std::thread::available_parallelism().ok().map(|count| count.get()),
                config: serde_json::json!({
                    "max_connections": wing.config().limits.max_connections,
                    "max_concurrent_admissions": wing.config().limits.max_concurrent_admissions,
                    "max_message_bytes": wing.config().limits.max_message_bytes,
                    "max_queue_bytes": wing.config().limits.max_queue_bytes,
                    "write_queue_capacity": wing.config().write_queue_capacity,
                    "inbound_messages_per_second": wing.config().limits.inbound_messages_per_second,
                    "inbound_bytes_per_second": wing.config().limits.inbound_bytes_per_second,
                    "maintenance_enabled": wing.config().maintenance.enabled,
                    "heartbeat_interval_ms": wing.config().heartbeat_interval.as_millis(),
                    "heartbeat_timeout_ms": wing.config().heartbeat_timeout.as_millis(),
                }),
                stats,
                resources,
                resource_error,
            };
            let Ok(payload) = serde_json::to_string(&sample) else { break; };
            if socket.send(Message::Text(payload.into())).await.is_err() { break; }
        }
    })
}

fn router(wing: RustWing) -> Router {
    Router::new()
        .route("/ws", get(websocket))
        .route("/metrics", get(metrics))
        .with_state(wing)
}

#[tokio::main]
async fn main() -> BenchResult<()> {
    let mut args = std::env::args().skip(1);
    match args.next().as_deref() {
        Some("server") => {
            let address: SocketAddr = args
                .next()
                .unwrap_or_else(|| "127.0.0.1:9001".into())
                .parse()?;
            let max_connections = args.next().unwrap_or_else(|| "10000".into()).parse()?;
            if args.next().is_some() {
                return Err(std::io::Error::other("unexpected server argument").into());
            }
            let mut config = RustWingConfig::default();
            config.limits.max_connections = max_connections;
            let wing = RustWing::from_config(config).await?;
            let listener = tokio::net::TcpListener::bind(address).await?;
            println!(
                "benchmark-only server: ws://{} (PID {})",
                listener.local_addr()?,
                std::process::id()
            );
            axum::serve(listener, router(wing)).await?;
        }
        Some(mode @ ("echo" | "broadcast" | "idle")) => {
            let options = client::Options::from_args(mode, args)?;
            let output = options.output.clone();
            let report = client::run(options).await?;
            let completed = report.completed;
            let bytes = serde_json::to_vec_pretty(&report)?;
            tokio::task::spawn_blocking(move || std::fs::write(output, bytes)).await??;
            println!("benchmark completed: {completed}");
            if !completed {
                return Err(
                    std::io::Error::other("benchmark failed; inspect the JSON report").into(),
                );
            }
        }
        _ => {
            return Err(std::io::Error::other(
                "usage: capacity server [bind] [max_connections] | capacity <echo|broadcast|idle> <ws://host:port> <connections> <rounds> <report.json>"
            ).into());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    struct Server {
        wing: RustWing,
        task: tokio::task::JoinHandle<std::io::Result<()>>,
    }

    impl Drop for Server {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    // Real socket smoke tests verify measurements and cleanup without asserting speed 真实 socket 冒烟测试验证测量和清理，不断言性能高低
    #[tokio::test]
    async fn modes_report_delivery_and_release_sessions() {
        tokio::time::timeout(Duration::from_secs(60), async {
            let wing = RustWing::from_config(RustWingConfig::default())
                .await
                .unwrap();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("ws://{}", listener.local_addr().unwrap());
            let app = router(wing.clone());
            let server = Server {
                wing,
                task: tokio::spawn(async move { axum::serve(listener, app).await }),
            };
            for mode in ["echo", "broadcast", "idle"] {
                let options = client::Options::smoke(mode, base.clone(), 8);
                let report = client::run(options).await.unwrap();
                assert!(report.completed, "{:?}", report.error);
                assert_eq!(report.ready_connections, 8);
                assert_eq!(report.closed_connections, 8);
                assert_eq!(report.delivery.count, if mode == "idle" { 0 } else { 16 });
                assert_eq!(report.snapshots[1].snapshot.stats["local_connections"], 8);
                assert_eq!(
                    report.snapshots.last().unwrap().snapshot.stats["active_transports"],
                    0
                );
                assert_eq!(server.wing.connection_count().unwrap(), 0);
            }
            server.wing.shutdown().await.unwrap();
        })
        .await
        .unwrap();
    }

    // Rejected admissions must produce a failed report and leave no partial load behind 接入被拒绝时必须生成失败报告且不遗留部分负载
    #[tokio::test]
    async fn admission_failure_is_reported_and_cleaned() {
        tokio::time::timeout(Duration::from_secs(30), async {
            let mut config = RustWingConfig::default();
            config.limits.max_connections = 1;
            let wing = RustWing::from_config(config).await.unwrap();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("ws://{}", listener.local_addr().unwrap());
            let app = router(wing.clone());
            let server = Server {
                wing,
                task: tokio::spawn(async move { axum::serve(listener, app).await }),
            };
            let report = client::run(client::Options::smoke("echo", base, 4))
                .await
                .unwrap();
            assert!(!report.completed);
            assert!(report.error.is_some());
            assert!(report.ready_connections < 4);
            assert_eq!(server.wing.connection_count().unwrap(), 0);
            server.wing.shutdown().await.unwrap();
        })
        .await
        .unwrap();
    }

    // Successful handshakes must not hide corrupted delivery samples 成功握手不能掩盖负载错误的投递样本
    #[tokio::test]
    async fn mismatched_delivery_fails_the_report() {
        struct BrokenEcho;
        #[async_trait]
        impl AxumMessageHandler for BrokenEcho {
            async fn handle_text(
                &self,
                context: AxumMessageContext,
                text: String,
            ) -> rust_wing_core::Result<()> {
                let payload = match serde_json::from_str::<Operation>(&text)? {
                    Operation::Echo(payload) if payload == "ready" => payload,
                    _ => "incorrect reply".into(),
                };
                context.session.enqueue(OutboundFrame::text(payload))
            }
        }
        tokio::time::timeout(Duration::from_secs(30), async {
            let wing = RustWing::from_config(RustWingConfig::default())
                .await
                .unwrap();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("ws://{}", listener.local_addr().unwrap());
            let app = Router::new()
                .route(
                    "/ws",
                    get(
                        |ws: WebSocketUpgrade,
                         Query(client): Query<ClientQuery>,
                         State(wing): State<RustWing>| async move {
                            upgrade_with_handler(
                                ws,
                                wing,
                                Identity::default_connection(format!("load-{}", client.client)),
                                BrokenEcho,
                            )
                        },
                    ),
                )
                .route("/metrics", get(metrics))
                .with_state(wing.clone());
            let server = Server {
                wing,
                task: tokio::spawn(async move { axum::serve(listener, app).await }),
            };
            let report = client::run(client::Options::smoke("echo", base, 4))
                .await
                .unwrap();
            assert!(!report.completed);
            assert_eq!(report.ready_connections, 4);
            assert_eq!(report.delivery.count, 0);
            assert!(report.error.as_ref().unwrap().contains("payload mismatch"));
            assert_eq!(server.wing.connection_count().unwrap(), 0);
            server.wing.shutdown().await.unwrap();
        })
        .await
        .unwrap();
    }
}
