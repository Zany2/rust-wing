use std::time::Duration;

use rust_wing_core::{RustWing, RustWingConfig};
use tokio::net::TcpListener;

mod routes;
mod socket;
#[cfg(test)]
mod tests;

type ExampleResult<T> = Result<T, Box<dyn std::error::Error>>;

#[tokio::main]
async fn main() -> ExampleResult<()> {
    let keys = routes::DemoKeys::new(
        std::env::var("RUST_WING_REFERENCE_USER_TOKEN")?,
        std::env::var("RUST_WING_REFERENCE_ADMIN_KEY")?,
    )?;
    let listener = TcpListener::bind("127.0.0.1:3002").await?;
    let wing = RustWing::from_config(RustWingConfig::default()).await?;
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let server = warp::serve(routes::application(wing.clone(), keys))
        .incoming(listener)
        .graceful(async {
            let _ = stopped.await;
        })
        .run();
    tokio::pin!(server);
    println!("Warp demo listening on 127.0.0.1:3002 with demo-only authentication");
    let signal = tokio::select! {
        () = &mut server => {
            wing.shutdown().await?;
            return Ok(());
        }
        result = shutdown_signal() => result,
    };
    wing.start_draining();
    // Keep serving readiness and existing sessions during drain 摘流期间保留就绪查询和已有会话
    let drain = async {
        tokio::time::sleep(Duration::from_secs(2)).await;
        let _ = stop.send(());
        wing.shutdown().await
    };
    let (cleanup, http) =
        tokio::join!(drain, tokio::time::timeout(Duration::from_secs(15), server));
    cleanup?;
    http?;
    signal?;
    Ok(())
}

// Handle both local Ctrl+C and container termination 同时处理本地 Ctrl+C 和容器终止信号
async fn shutdown_signal() -> std::io::Result<()> {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result,
            _ = terminate.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await
}
