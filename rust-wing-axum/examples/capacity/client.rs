use std::{
    collections::HashSet,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};

use futures_util::{SinkExt, StreamExt};
use serde::Serialize;
use tokio::{
    net::TcpStream,
    sync::{Semaphore, mpsc, watch},
    task::JoinSet,
};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};

use super::{
    BenchResult, Operation,
    report::{Distribution, Measurement, Snapshot},
};

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

pub(super) struct Options {
    pub(super) output: PathBuf,
    mode: String,
    base: String,
    connections: usize,
    rounds: usize,
    payload_bytes: usize,
    concurrency: usize,
    interval: Duration,
    timeout: Duration,
}

impl Options {
    pub(super) fn from_args(
        mode: &str,
        mut args: impl Iterator<Item = String>,
    ) -> BenchResult<Self> {
        let mut next = || {
            args.next()
                .ok_or_else(|| std::io::Error::other("missing client argument"))
        };
        let base = next()?;
        let connections = next()?.parse()?;
        let rounds = next()?.parse()?;
        let output = next()?.into();
        if args.next().is_some() {
            return Err(std::io::Error::other("unexpected client argument").into());
        }
        let options = Self {
            mode: mode.into(),
            base: base.trim_end_matches('/').into(),
            connections,
            rounds,
            output,
            payload_bytes: setting("RUST_WING_BENCH_PAYLOAD_BYTES", 256)? as usize,
            concurrency: setting("RUST_WING_BENCH_CONNECT_CONCURRENCY", 32)? as usize,
            interval: Duration::from_millis(setting("RUST_WING_BENCH_INTERVAL_MS", 1000)?),
            timeout: Duration::from_secs(setting("RUST_WING_BENCH_TIMEOUT_SECS", 10)?),
        };
        options.validate()?;
        Ok(options)
    }

    fn validate(&self) -> BenchResult<()> {
        if !self.base.starts_with("ws://")
            || self.connections == 0
            || self.connections > 100_000
            || self.rounds == 0
            || self
                .rounds
                .checked_mul(self.connections)
                .is_none_or(|count| count > 1_000_000)
            || !(32..=60 * 1024).contains(&self.payload_bytes)
            || self.concurrency == 0
            || self.timeout.is_zero()
            || self.timeout > Duration::from_secs(300)
            || self.interval > Duration::from_secs(60)
            || (self.mode == "idle" && self.interval.is_zero())
        {
            return Err(std::io::Error::other(
                "invalid benchmark settings; see docs/performance.md",
            )
            .into());
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn smoke(mode: &str, base: String, connections: usize) -> Self {
        Self {
            mode: mode.into(),
            base,
            connections,
            rounds: 2,
            output: PathBuf::new(),
            payload_bytes: 64,
            concurrency: 4,
            interval: Duration::from_millis(5),
            timeout: Duration::from_secs(10),
        }
    }
}

fn setting(name: &str, default: u64) -> BenchResult<u64> {
    match std::env::var(name) {
        Ok(value) => Ok(value.parse()?),
        Err(std::env::VarError::NotPresent) => Ok(default),
        Err(error) => Err(error.into()),
    }
}

#[derive(Serialize)]
pub(super) struct Report {
    schema_version: u8,
    mode: String,
    requested_connections: usize,
    pub(super) ready_connections: usize,
    rounds: usize,
    payload_bytes: usize,
    connect_concurrency: usize,
    interval_ms: u128,
    operation_timeout_ms: u128,
    connect_elapsed_seconds: f64,
    measurement_elapsed_seconds: f64,
    observed_deliveries_per_second: Option<f64>,
    connection_ready: Distribution,
    pub(super) delivery: Distribution,
    expected_deliveries: usize,
    pub(super) closed_connections: usize,
    pub(super) completed: bool,
    pub(super) error: Option<String>,
    pub(super) snapshots: Vec<Measurement>,
}

#[derive(Clone)]
enum Phase {
    Wait,
    Send {
        round: usize,
        payload: Arc<str>,
        request: Arc<str>,
        broadcast: bool,
        started: Instant,
    },
    Finish,
}

enum Event {
    Ready {
        client: usize,
        elapsed_us: u64,
    },
    Delivered {
        client: usize,
        round: usize,
        elapsed_us: u64,
    },
    Closed,
    Failed {
        client: usize,
        error: String,
    },
}

// A broadcast can arrive between polling changed() and reading the socket 广播可能在轮询轮次通知与读取连接之间到达
fn unseen_broadcast(
    client: usize,
    phase: &mut watch::Receiver<Phase>,
) -> Option<(usize, Arc<str>, Instant)> {
    if client == 0 || !phase.has_changed().ok()? {
        return None;
    }
    match &*phase.borrow_and_update() {
        Phase::Send {
            round,
            payload,
            broadcast: true,
            started,
            ..
        } => Some((*round, payload.clone(), *started)),
        _ => None,
    }
}

// Each socket has one reader throughout ramp-up, measurement, and idle periods 每条 socket 在接入、测量和空闲期间始终保持一个读任务
async fn worker(
    client: usize,
    options: Arc<Options>,
    slots: Arc<Semaphore>,
    mut phase: watch::Receiver<Phase>,
    events: mpsc::Sender<Event>,
) {
    let result: BenchResult<()> = async {
        let permit = slots.acquire().await?;
        let started = Instant::now();
        let mut socket = tokio::time::timeout(options.timeout, async {
            let (mut socket, _) = connect_async(format!("{}/ws?client={client}", options.base)).await?;
            socket.send(Message::Text(serde_json::to_string(&Operation::Echo("ready".into()))?.into())).await?;
            if read_text(&mut socket).await? != "ready" { return Err(std::io::Error::other("invalid warmup reply").into()); }
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(socket)
        }).await??;
        drop(permit);
        events.send(Event::Ready { client, elapsed_us: micros(started.elapsed()) }).await?;
        let mut expected: Option<(usize, Arc<str>, Instant)> = None;
        loop {
            tokio::select! {
                // Set expectations before reading a fast broadcast reply 读取快速广播响应前先设置预期内容
                biased;
                changed = phase.changed() => {
                    changed?;
                    let current = phase.borrow_and_update().clone();
                    match current {
                        Phase::Wait => {}
                        Phase::Send { round, payload, request, broadcast, started } => {
                            let sent = if broadcast { started } else { Instant::now() };
                            expected = Some((round, payload, sent));
                            if !broadcast || client == 0 {
                                socket.send(Message::Text(request.to_string().into())).await?;
                            }
                        }
                        Phase::Finish => {
                            tokio::time::timeout(options.timeout, async {
                                socket.close(None).await?;
                                while let Some(message) = socket.next().await {
                                    match message? {
                                        Message::Close(_) => return Ok::<_, Box<dyn std::error::Error + Send + Sync>>(()),
                                        Message::Ping(_) => socket.flush().await?,
                                        _ => {}
                                    }
                                }
                                Err(std::io::Error::other("socket ended without a close acknowledgement").into())
                            }).await??;
                            events.send(Event::Closed).await?;
                            return Ok(());
                        }
                    }
                }
                message = socket.next() => {
                    match message.ok_or_else(|| std::io::Error::other("socket ended"))?? {
                        Message::Text(text) => {
                            let (round, payload, sent) = expected.take()
                                .or_else(|| unseen_broadcast(client, &mut phase))
                                .ok_or_else(|| std::io::Error::other("unexpected or duplicate reply"))?;
                            if text.as_str() != payload.as_ref() { return Err(std::io::Error::other("reply payload mismatch").into()); }
                            let elapsed_us = micros(sent.elapsed());
                            events.send(Event::Delivered { client, round, elapsed_us }).await?;
                        }
                        Message::Ping(_) => socket.flush().await?,
                        Message::Pong(_) => {}
                        _ => return Err(std::io::Error::other("unexpected frame or closed socket").into()),
                    }
                }
            }
        }
    }.await;
    if let Err(error) = result {
        let _ = events
            .send(Event::Failed {
                client,
                error: error.to_string(),
            })
            .await;
    }
}

async fn read_text(socket: &mut Socket) -> BenchResult<String> {
    while let Some(message) = socket.next().await {
        match message? {
            Message::Text(text) => return Ok(text.to_string()),
            Message::Ping(_) => socket.flush().await?,
            Message::Pong(_) => {}
            _ => return Err(std::io::Error::other("expected text reply").into()),
        }
    }
    Err(std::io::Error::other("socket ended before reply").into())
}

fn micros(duration: Duration) -> u64 {
    duration.as_micros().min(u64::MAX as u128) as u64
}

#[test]
fn early_broadcast_consumes_only_one_unseen_round() {
    let (sender, mut receiver) = watch::channel(Phase::Wait);
    let started = Instant::now();
    for broadcast in [true, false] {
        sender.send_replace(Phase::Send {
            round: 7,
            payload: "7:payload".into(),
            request: "request".into(),
            broadcast,
            started,
        });
        assert!(unseen_broadcast(0, &mut receiver).is_none());
        let expected = broadcast.then(|| (7, Arc::from("7:payload"), started));
        assert_eq!(unseen_broadcast(1, &mut receiver), expected);
        assert!(unseen_broadcast(1, &mut receiver).is_none());
    }
}

async fn snapshot(
    socket: &mut Socket,
    phase: &str,
    started: Instant,
    timeout: Duration,
) -> BenchResult<Measurement> {
    let sample = tokio::time::timeout(timeout, async {
        socket.send(Message::Text("snapshot".into())).await?;
        Ok::<Snapshot, Box<dyn std::error::Error + Send + Sync>>(serde_json::from_str(
            &read_text(socket).await?,
        )?)
    })
    .await??;
    Ok(Measurement {
        phase: phase.into(),
        elapsed_seconds: started.elapsed().as_secs_f64(),
        snapshot: sample,
    })
}

async fn event(events: &mut mpsc::Receiver<Event>, timeout: Duration) -> BenchResult<Event> {
    let received = tokio::time::timeout(timeout, events.recv())
        .await?
        .ok_or_else(|| std::io::Error::other("client workers ended"))?;
    match received {
        Event::Failed { client, error } => {
            Err(std::io::Error::other(format!("client {client}: {error}")).into())
        }
        event => Ok(event),
    }
}

pub(super) async fn run(options: Options) -> BenchResult<Report> {
    options.validate()?;
    let started = Instant::now();
    let (mut control, _) = tokio::time::timeout(
        options.timeout,
        connect_async(format!("{}/metrics", options.base)),
    )
    .await??;
    let mut report = Report {
        schema_version: 1,
        mode: options.mode.clone(),
        requested_connections: options.connections,
        ready_connections: 0,
        rounds: options.rounds,
        payload_bytes: options.payload_bytes,
        connect_concurrency: options.concurrency.min(options.connections),
        interval_ms: options.interval.as_millis(),
        operation_timeout_ms: options.timeout.as_millis(),
        connect_elapsed_seconds: 0.0,
        measurement_elapsed_seconds: 0.0,
        observed_deliveries_per_second: None,
        connection_ready: Distribution::from_samples(Vec::new()),
        delivery: Distribution::from_samples(Vec::new()),
        expected_deliveries: if options.mode == "idle" {
            0
        } else {
            options.connections * options.rounds
        },
        closed_connections: 0,
        completed: false,
        error: None,
        snapshots: Vec::new(),
    };
    report
        .snapshots
        .push(snapshot(&mut control, "before_connections", started, options.timeout).await?);
    let baseline = &report.snapshots[0].snapshot.stats;
    if baseline["local_connections"] != 0
        || baseline["active_transports"] != 0
        || baseline["pending_presence_cleanup"] != 0
    {
        return Err(
            std::io::Error::other("benchmark server must have no existing sessions").into(),
        );
    }
    let options = Arc::new(options);
    let slots = Arc::new(Semaphore::new(report.connect_concurrency));
    let (phase, state) = watch::channel(Phase::Wait);
    let (sender, mut events) = mpsc::channel(1024);
    let mut workers = JoinSet::new();
    let mut connects = Vec::new();
    let mut deliveries = Vec::new();
    let ramp_started = Instant::now();
    let mut measurement_started = None;
    let outcome: BenchResult<()> = async {
        for client in 0..options.connections {
            workers.spawn(worker(client, options.clone(), slots.clone(), state.clone(), sender.clone()));
        }
        let mut ready = HashSet::new();
        for _ in 0..options.connections {
            match event(&mut events, options.timeout + Duration::from_secs(1)).await? {
                Event::Ready { client, elapsed_us } if ready.insert(client) => {
                    report.ready_connections += 1;
                    connects.push(elapsed_us);
                }
                _ => return Err(std::io::Error::other("invalid ready event").into()),
            }
        }
        report.connect_elapsed_seconds = ramp_started.elapsed().as_secs_f64();
        report.snapshots.push(snapshot(&mut control, "connections_ready", started, options.timeout).await?);
        let measuring = Instant::now();
        measurement_started = Some(measuring);
        if options.mode == "idle" {
            tokio::select! {
                _ = tokio::time::sleep(options.interval * options.rounds as u32) => {}
                unexpected = event(&mut events, options.interval * options.rounds as u32 + options.timeout) => {
                    unexpected?;
                    return Err(std::io::Error::other("unexpected idle event").into());
                }
            }
        } else {
            for round in 0..options.rounds {
                if round != 0 { tokio::time::sleep(options.interval).await; }
                let prefix = format!("{round}:");
                let payload: Arc<str> = format!("{prefix}{}", "x".repeat(options.payload_bytes - prefix.len())).into();
                let operation = if options.mode == "broadcast" { Operation::Broadcast(payload.to_string()) } else { Operation::Echo(payload.to_string()) };
                let request: Arc<str> = serde_json::to_string(&operation)?.into();
                phase.send_replace(Phase::Send { round, payload, request, broadcast: options.mode == "broadcast", started: Instant::now() });
                let mut received = HashSet::new();
                // One deadline covers the entire fanout, not one timeout per recipient 一个期限覆盖整轮扇出，而不是每个接收者分别计时
                tokio::time::timeout(options.timeout, async {
                    while received.len() != options.connections {
                        match event(&mut events, options.timeout).await? {
                            Event::Delivered { client, round: observed, elapsed_us } if observed == round && received.insert(client) => deliveries.push(elapsed_us),
                            _ => return Err(std::io::Error::other("duplicate or out-of-order delivery").into()),
                        }
                    }
                    Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
                }).await??;
            }
        }
        report.measurement_elapsed_seconds = measuring.elapsed().as_secs_f64();
        report.snapshots.push(snapshot(&mut control, "after_measurement", started, options.timeout).await?);
        phase.send_replace(Phase::Finish);
        tokio::time::timeout(options.timeout + Duration::from_secs(1), async {
            for _ in 0..options.connections {
                match event(&mut events, options.timeout).await? {
                    Event::Closed => report.closed_connections += 1,
                    _ => return Err(std::io::Error::other("invalid close event").into()),
                }
            }
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
        }).await??;
        while let Some(result) = workers.join_next().await { result?; }
        Ok(())
    }.await;
    if let Err(error) = outcome {
        report.error = Some(error.to_string());
        if report.connect_elapsed_seconds == 0.0 {
            report.connect_elapsed_seconds = ramp_started.elapsed().as_secs_f64();
        }
        if report.measurement_elapsed_seconds == 0.0 {
            if let Some(time) = measurement_started {
                report.measurement_elapsed_seconds = time.elapsed().as_secs_f64();
            }
        }
        workers.abort_all();
        while workers.join_next().await.is_some() {}
    }
    // Admission and transport removal may finish just after the close handshake 接入和传输清理可能在关闭握手后才完成
    let cleanup = tokio::time::timeout(options.timeout, async {
        loop {
            let sample = snapshot(&mut control, "after_cleanup", started, options.timeout).await?;
            if sample.snapshot.stats["local_connections"] == 0
                && sample.snapshot.stats["active_transports"] == 0
                && sample.snapshot.stats["pending_presence_cleanup"] == 0
            {
                return Ok::<_, Box<dyn std::error::Error + Send + Sync>>(sample);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    let cleanup = match cleanup {
        Ok(result) => result,
        Err(error) => Err(error.into()),
    };
    match cleanup {
        Ok(sample) => report.snapshots.push(sample),
        Err(error) => {
            report.error = Some(format!(
                "{}; cleanup failed: {error}",
                report.error.as_deref().unwrap_or("measurement completed")
            ))
        }
    }
    report.completed = report.error.is_none();
    if options.mode != "idle" && report.measurement_elapsed_seconds > 0.0 {
        report.observed_deliveries_per_second =
            Some(deliveries.len() as f64 / report.measurement_elapsed_seconds);
    }
    report.connection_ready = Distribution::from_samples(connects);
    report.delivery = Distribution::from_samples(deliveries);
    Ok(report)
}
