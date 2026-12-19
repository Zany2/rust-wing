# Testing RustWing / RustWing 测试指南

[English](#english) · [简体中文](#简体中文) · [CI](../.github/workflows/ci.yml)

## English

Run commands from the repository root. Use disposable brokers for integration tests. The CI configuration describes coverage, and results depend on the revision tested.

### Workspace and sockets

```bash
cargo fmt --all -- --check
cargo check --workspace --all-targets --locked
cargo test --workspace --locked
cargo test --workspace --all-features --locked
```

Run feature-specific tests when working on infrastructure adapters:

```bash
cargo test -p rust-wing-adapter --features redis
cargo test -p rust-wing-adapter --features nats
cargo test -p rust-wing-adapter --features kafka
```

Run the real-socket Axum integration tests independently with:

```bash
cargo test -p rust-wing-axum --test websocket
```

These tests bind only ephemeral `127.0.0.1` ports and stop their test servers on
completion or assertion failure. They cover upgrade rejection, authentication,
Ping/Pong, heartbeats, business messages, closing handshakes, and abrupt disconnects.

Run bounded load smoke tests with `cargo test -p rust-wing-core --test load`.
They cover 512 concurrent sessions with mixed queue consumption and shutdown of
256 managed transports, including route cleanup. They assert correctness rather
than throughput or production capacity.

For real WS measurements, the separate `capacity` example covers echo, broadcast,
and idle connections, reporting connection readiness, P50/P95/P99, server CPU/RSS,
and cleanup. See [Performance and capacity baseline](./performance.md) for
build commands, parameters, report semantics, and staged experiments. Large runs
are explicit; CI checks only small-scale correctness without performance thresholds.

### Redis and NATS

Real broker tests are ignored by default. Configure dedicated test instances
before running them, for example in PowerShell:

```powershell
$env:RUST_WING_TEST_REDIS_URL = 'redis://127.0.0.1:6379'
cargo test -p rust-wing-adapter --features redis --test broker_lifecycle -- --ignored --skip redis_sentinel_recovers_after_promotion
cargo test -p rust-wing-adapter --features redis --lib -- --ignored
$env:RUST_WING_TEST_NATS_URL = 'nats://127.0.0.1:4222'
cargo test -p rust-wing-adapter --features nats --test broker_lifecycle -- --ignored
```

Redis and NATS socket-loss tests require standalone plaintext TCP instances.
An ephemeral loopback proxy disconnects only the test's sockets. The tests cover
admission, reconnection and delivery. Redis scenarios also cover migration after
lease loss, delivery between managed nodes and reuse of a released node ID.
The proxy has a local test that runs without a broker. The separate
[Sentinel scenario](./cluster-recovery.md) requires a dedicated deployment and manual promotion.

### Kafka readiness and offsets

On a non-Windows host, set `RUST_WING_TEST_KAFKA_BROKERS` and run
`cargo test -p rust-wing-adapter --features kafka --test broker_lifecycle kafka_subscriber_restarts_and_delivers -- --ignored`.
This checks consumer restart and delivery. Broker outage recovery is a separate
operator-controlled test: run
`cargo test -p rust-wing-adapter --features kafka --test broker_lifecycle kafka_subscriber_recovers_after_operator_outage -- --ignored --nocapture`,
then stop and restart the dedicated test broker when prompted. It checks admission
degradation and idle recovery before publishing the next message. Kafka metadata can redirect
connections, so the Redis/NATS proxy test does not provide equivalent fault injection.
Kafka tests require topic auto-creation and leave uniquely scoped
`rust-wing-test.node-*` topics and consumer groups for test-instance cleanup.
TLS, clustered broker failover, and production-scale capacity require separate
environment validation.

Kafka checked subscriber startup waits at most 15 seconds for readiness.
Readiness uses one-second librdkafka statistics: a steady non-empty assignment,
active known partitions, and live connections to their fetch brokers. Rebalance
and error callbacks close admission; buffered messages cannot override that state.
An empty topic can become ready without a business message. Node topics must be
precreated or the broker must allow auto-creation; the node consumer enables its
client-side auto-creation setting.

On non-Windows hosts, `cargo test -p rust-wing-adapter --features kafka --test kafka_readiness`
uses a temporary native mock cluster to check idle assignment, outage, and
message-free recovery. It needs no external Kafka instance, but covers only the
mock protocol implementation. `.github/workflows/ci.yml` runs default and all-feature
tests plus independent adapter feature checks on Windows and Linux. The Linux
job builds and tests the native Kafka implementation; Windows checks its explicit
unsupported surface. These jobs run after the workflow is pushed to GitHub.

Also on non-Windows hosts, run
`cargo test -p rust-wing-adapter --features kafka --test kafka_delivery` to verify
exact committed offsets, same-group restart after delivery failure, retention of
an invalid first record, and skipping old messages and Close frames when reusing
a NodeId. These tests use the native mock cluster. Windows excludes native tests
and runs portable delivery/commit-order and handle-lifecycle tests instead.
When `RUST_WING_TEST_KAFKA_BROKERS` is set, the same assertions run against that
dedicated real broker instead of the mock. Topic-creation permission is required;
each run creates unique `rust-wing-test.*` topics for the test environment to clean up.

### Two-node routing and CI

The independent Linux `brokers` CI job starts disposable Redis 7.4.2, NATS 2.10.26,
and Kafka 3.9.1 services. It exercises Redis route takeover and pagination,
Redis/NATS socket-loss recovery, two-node delivery and NodeId reuse across all
three transports, Kafka checkpoint recovery and historical-message isolation,
and idle readiness recovery after stopping the real Kafka service. Services have
startup checks and broker logs are printed on failure. The job explicitly runs
the selected ignored tests without external accounts or credentials; it executes
on GitHub after the workflow is pushed.

For the two-node NATS/Kafka tests in `distributed_transports`, configure the Redis
and corresponding broker environment variables, then run:

```sh
cargo test -p rust-wing-adapter --features redis,nats --test distributed_transports -- --ignored
# Kafka requires a non-Windows host
cargo test -p rust-wing-adapter --features redis,kafka --test distributed_transports -- --ignored
```

The Kafka outage test still supports the manual procedure above. CI instead uses
`.github/scripts/kafka-outage.sh` to control one dedicated disposable container.
On Linux, set `KAFKA_CONTAINER` to its container ID and
`RUST_WING_TEST_KAFKA_BROKERS`, then run the script with Bash. Phase files under
`RUST_WING_TEST_KAFKA_CONTROL_DIR` coordinate the test and controller: the broker
is restarted only after the test observes degraded admission. On failure the
script also attempts to restore the container and terminate the test process.
Do not point this script at shared or production Kafka. This automation covers
standalone plaintext services, not TLS, clustered failover, or production capacity.

CI also checks the `redis,nats` and `redis,kafka` combinations, builds library docs on Linux and checks all targets from the unpacked libraries on Linux and Windows. See the [release guide](./release.md).

## 简体中文

请从仓库根目录运行命令。外部服务测试应使用可随时销毁的独立环境。CI 配置描述的是覆盖范围，实际结果以被测提交为准。

### 工作区与 WebSocket

```bash
cargo fmt --all -- --check
cargo check --workspace --all-targets --locked
cargo test --workspace --locked
cargo test --workspace --all-features --locked
```

修改基础设施适配器时，可以运行对应 feature 测试：

```bash
cargo test -p rust-wing-adapter --features redis
cargo test -p rust-wing-adapter --features nats
cargo test -p rust-wing-adapter --features kafka
```

Axum 的真实 socket 集成测试可单独运行：

```bash
cargo test -p rust-wing-axum --test websocket
```

测试仅绑定 `127.0.0.1` 的随机临时端口，并在结束或断言失败时停止测试服务；
覆盖升级拒绝、认证、Ping/Pong、心跳、业务消息、关闭握手与异常断开。

运行 `cargo test -p rust-wing-core --test load` 可执行有界负载冒烟测试：覆盖 512 个
并发会话的快慢消费者隔离，以及 256 个托管传输批量关闭后的路由清理。这些测试
验证正确性，不作为吞吐量或生产容量基准。

真实 WS 性能测量使用独立的 `capacity` 示例，覆盖 Echo、广播和空闲连接，输出连接
就绪耗时、P50/P95/P99、服务端 CPU／驻留内存及清理结果。构建、参数、JSON 报告
解释和逐级容量实验步骤见 [性能与容量基线](./performance.md)。大规模负载须
显式运行；CI 仅执行小规模正确性检查，不设置性能阈值。

### Redis 和 NATS

真实消息组件测试默认忽略。准备独立测试实例后，可在 PowerShell 中执行：

```powershell
$env:RUST_WING_TEST_REDIS_URL = 'redis://127.0.0.1:6379'
cargo test -p rust-wing-adapter --features redis --test broker_lifecycle -- --ignored --skip redis_sentinel_recovers_after_promotion
cargo test -p rust-wing-adapter --features redis --lib -- --ignored
$env:RUST_WING_TEST_NATS_URL = 'nats://127.0.0.1:4222'
cargo test -p rust-wing-adapter --features nats --test broker_lifecycle -- --ignored
```

Redis/NATS 断线测试要求使用单节点明文 TCP 实例。临时本地代理仅断开测试自己的连接，
验证接入降级、自动恢复和恢复后投递。Redis 还覆盖租约失效后的房间成员迁移、托管双节点
远程投递和已释放节点标识的立即复用。代理自身有无需消息组件即可执行的本地测试。
[Sentinel 场景](./cluster-recovery.md)需在专用环境单独运行，并由环境管理者切主。

### Kafka 就绪与消费位点

Kafka 测试需在非 Windows 主机设置 `RUST_WING_TEST_KAFKA_BROKERS`，再执行
`cargo test -p rust-wing-adapter --features kafka --test broker_lifecycle kafka_subscriber_restarts_and_delivers -- --ignored`，
验证消费者重启和投递。消息组件宕机恢复采用独立的人工控制测试：执行
`cargo test -p rust-wing-adapter --features kafka --test broker_lifecycle kafka_subscriber_recovers_after_operator_outage -- --ignored --nocapture`，
根据提示停止并重启专用测试 Kafka，验证接入降级，以及发送下一条消息前的空闲恢复。
Kafka 元数据可能重定向连接，因此 Redis/NATS 的代理测试不能提供等效的故障注入。
Kafka 测试要求允许自动创建 topic，测试后留下独立的 `rust-wing-test.node-*` topic
和消费组，供测试实例清理。
TLS、消息组件集群故障转移和生产规模容量仍需单独的环境验证。

Kafka 校验式订阅启动最多等待 `15s` 就绪。就绪判断使用每秒一次的 librdkafka 统计：
消费组分配稳定且非空、分区已知并处于拉取状态、对应拉取 broker 的连接正常。
重平衡和错误回调会停止接入，缓冲的业务消息不能覆盖该状态。空 topic 无需业务消息
也可就绪。节点 topic 应预先创建，或允许 broker 自动创建；节点消费者已开启客户端
的自动创建选项。

非 Windows 主机可运行 `cargo test -p rust-wing-adapter --features kafka --test kafka_readiness`，
通过临时原生模拟集群验证空闲分配、断线及无消息恢复，无需外部 Kafka 实例；该测试
仅覆盖模拟实现支持的协议范围。`.github/workflows/ci.yml` 已配置 Windows/Linux
默认及全 feature 测试、独立 adapter feature 检查。Linux 任务会构建并测试原生 Kafka
实现，Windows 检查明确的不可用接口；这些任务需将 workflow 推送到 GitHub 后运行。

同样在非 Windows 主机运行
`cargo test -p rust-wing-adapter --features kafka --test kafka_delivery`，验证精确提交
位置、投递失败后的同组重启、首条坏消息保留，以及复用 NodeId 时跳过旧消息和旧
Close 帧。未设置 `RUST_WING_TEST_KAFKA_BROKERS` 时使用原生模拟集群；设置后在
指定真实 Kafka 上运行同一组断言，需要创建 topic 的权限。每次测试创建独立的
`rust-wing-test.*` topic，测试环境负责清理。Windows 排除这些原生测试，仅运行
可移植的投递／确认顺序和句柄生命周期测试。

### 双节点路由与 CI

CI 的独立 `brokers` 任务在 Linux 上启动 Redis 7.4.2、NATS 2.10.26 和 Kafka 3.9.1
临时服务。它检查 Redis 路由接管与分页、Redis/NATS 订阅断线恢复、三种传输的双节点
投递与 NodeId 释放复用、Kafka offset 恢复和历史消息隔离，以及真实 Kafka 停机后
无需业务消息的就绪恢复。服务有启动检查，失败时输出消息组件日志；该任务会实际
执行选定的 ignored 测试，不依赖外部账号或凭据。工作流推送后才会在 GitHub 执行。

双节点 NATS/Kafka 测试位于 `distributed_transports`。设置测试 Redis 和对应消息组件
环境变量后，运行：

```sh
cargo test -p rust-wing-adapter --features redis,nats --test distributed_transports -- --ignored
# Kafka requires a non-Windows host Kafka 需要非 Windows 主机
cargo test -p rust-wing-adapter --features redis,kafka --test distributed_transports -- --ignored
```

Kafka 停机测试仍支持上述人工操作方式。CI 使用 `.github/scripts/kafka-outage.sh`
控制专用临时容器：设置 `KAFKA_CONTAINER` 为其容器 ID，并设置
`RUST_WING_TEST_KAFKA_BROKERS` 后，在 Linux 上用 Bash 运行脚本。脚本通过
`RUST_WING_TEST_KAFKA_CONTROL_DIR` 中的阶段文件与测试协调，只在观察到连接降级后
恢复容器；测试失败时也会尝试重新启动容器并终止测试进程。不要把该脚本指向共享
或生产 Kafka。自动化覆盖单节点明文服务，不代表已验证 TLS、集群故障转移或生产容量。

CI 还检查 `redis,nats` 和 `redis,kafka` 组合，在 Linux 上生成库文档，并在 Linux 和 Windows 上从解包后的源码编译全部库目标。详见[发布指南](./release.md)。
