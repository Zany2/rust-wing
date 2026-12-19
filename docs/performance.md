# 性能与容量基线 / Performance and capacity baseline

`rust-wing-axum/examples/capacity.rs` 提供独立的服务端和负载客户端，使用真实 TCP / WS
连接测量单节点基础能力。它复用现有依赖，不影响公共 API。现有 core `load` 测试仍是
正确性冒烟测试；本工具也没有预设“框架支持多少连接”的结论。

The capacity example runs a server and load generator in separate processes over
real TCP/WebSocket connections. It measures standalone WS behavior, not distributed
delivery or production capacity. No new dependencies or public library APIs are added.

## 构建与运行 / Build and run

先构建 release 二进制，避免将编译时间、Cargo 输出或调试构建混入性能比较：

```sh
cargo build --release -p rust-wing-axum --example capacity --locked
```

Windows 的二进制是 `target/release/examples/capacity.exe`，Linux 是
`target/release/examples/capacity`。两个终端分别运行服务端和客户端。以下以 Linux 为例：

```sh
# Terminal 1: benchmark-only server, 10,000 managed sessions
target/release/examples/capacity server 127.0.0.1:9001 10000

# Terminal 2: 1,000 connections, 30 rounds, JSON report
target/release/examples/capacity echo ws://127.0.0.1:9001 1000 30 target/echo-1000.json
target/release/examples/capacity broadcast ws://127.0.0.1:9001 1000 30 target/broadcast-1000.json
target/release/examples/capacity idle ws://127.0.0.1:9001 1000 30 target/idle-1000.json
```

在 Windows PowerShell 中使用对应的 `.exe` 路径即可。输出目录须事先存在；`target`
在构建后已经存在。每次只运行一个负载客户端，并使用没有其他连接的专用服务端。
客户端完成后会关闭自身连接；服务端供下一轮使用，实验结束后手动停止服务端。

Build once with `--release`, then run the binary in two terminals. On Windows use
`target/release/examples/capacity.exe`. The output directory must already exist.
Use an otherwise empty dedicated server and run one load generator at a time.
Clients close their own sessions; stop the server manually after the experiment.

服务端默认监听 `127.0.0.1:9001`，最大连接数默认 `10000`。可显式传入其他绑定地址
和连接上限。它使用演示身份、公开的 WS 测量接口及资源查询接口，**仅用于隔离的压测
环境**。保持框架默认的队列、消息预算、入站限流和后台维护配置；只改变指定的连接
上限。不要把这个示例替换成生产服务。它不支持 WSS 基线测量。

The server uses demo identities and unauthenticated benchmark endpoints. Run it
only in an isolated test environment. Queue budgets, traffic limits, and maintenance
retain framework defaults; only the requested connection cap changes. This tool
measures WS, not WSS, authentication services, proxies, or infrastructure adapters.

## 参数与场景 / Parameters and scenarios

客户端参数为 `<echo|broadcast|idle> <ws://host:port> <connections> <rounds> <report.json>`。
URL 只填写根地址，不带 `/ws` 或查询参数。可通过环境变量调整以下参数：

| 环境变量 / Variable | 默认 / Default | 含义 / Meaning |
| --- | --- | --- |
| `RUST_WING_BENCH_PAYLOAD_BYTES` | 256 | 返回的业务文本字节数，不含 JSON 请求包装或 WS 开销；32–61440 字节。 |
| `RUST_WING_BENCH_CONNECT_CONCURRENCY` | 32 | 并发握手与首次 Echo 数，实际取连接数与配置值的较小者。 |
| `RUST_WING_BENCH_INTERVAL_MS` | 1000 | 两个已完成轮次之间的等待；0–60000 毫秒，idle 必须大于 0。 |
| `RUST_WING_BENCH_TIMEOUT_SECS` | 10 | 握手与首次 Echo、整轮投递、关闭和最终清理的期限；1–300 秒。 |

最多配置 `100000` 个客户端，且 `connections × rounds ≤ 1000000`，限制客户端任务和
精确分位数样本的内存使用。这些是负载工具的预算，不是 RustWing 的容量结论。
超过框架默认入站速率或连接上限时，工具会报告失败，不会自动放宽限额或重试。

- `echo`：每轮每条连接发送一条请求，校验原始负载，测量发送到收到 Echo 的 RTT。
- `broadcast`：每轮仅客户端 0 请求一次广播，全部连接接收并校验同一负载。延迟从
  客户端协调器发布该轮指令开始，到各接收者实际读到帧为止，包含客户端调度、请求
  上传、服务端扇出及网络读取，不是纯服务端耗时或跨机器单向延迟。
- `idle`：保持连接 `rounds × interval`，持续驱动读端并回应 Ping，不发送业务负载。
  空闲场景没有投递样本，延迟分位数为 `null`。

所有连接必须完成一次首次 Echo，才能进入测量。工具在接入等待期间也持续读取已有
连接，不靠不读 socket 来模拟“空闲”。每条连接最多有一条未完成的业务请求；下一轮
等待当前轮全部接收完成，因此这是闭环负载，慢响应会降低实际发送速率。它不能替代
固定开放到达率测试，结果可能受负载客户端调度或 CPU 饱和影响。

Echo measures per-connection RTT. Broadcast measures coordinator-to-recipient
observation latency, including generator scheduling and fanout. Idle holds sockets
open and responds to probes. Every connection completes an initial Echo before
measurement. This is a closed-loop workload with one outstanding request per
connection, not an open-loop arrival-rate or one-way network benchmark. Limits are
kept active and failures are reported rather than retried or silently excluded.

## 报告含义 / Reading the report

JSON 报告的 `schema_version` 为 `1`，包括请求参数、实际就绪连接数、轮次、握手并发、
接入阶段总时间、业务阶段总时间、延迟分布、预期接收量和已确认关闭数量。

| 字段 / Field | 含义 / Meaning |
| --- | --- |
| `completed` / `error` | 是否完成全部测量与清理；运行中失败会保留报告并以非零状态退出。 |
| `connection_ready` | 取得接入并发名额之后，从握手开始到首次 Echo 完成的耗时，含服务端接入。 |
| `delivery` | 成功且负载匹配的接收样本；单位微秒，P50/P95/P99 使用最近秩法。 |
| `expected_deliveries` | Echo／广播为连接数乘以轮次，idle 为零。失败报告中的实际样本可能少于预期。 |
| `observed_deliveries_per_second` | 成功接收量除以业务阶段总时间，包含配置的轮次等待；是实际闭环接收率，不是饱和吞吐上限。idle 为 `null`。 |
| `closed_connections` | 收到关闭响应的客户端数量；错误路径可直接取消 socket，不计为确认关闭。 |
| `snapshots` | 接入前、全部就绪、测量结束、清理结束四个阶段的资源和框架统计；失败时部分阶段可能缺失。 |

连接前的控制接口不可达、参数非法或报告文件写入失败时，命令可能无法生成报告。
不要把失败报告里较低的延迟分位数当作通过：分位数只包含成功样本。连接、帧或期限
错误会终止该轮实验，取消剩余客户端，并等待服务端连接、传输任务和待清理路由归零。

资源快照包含服务端 PID、OS、架构、逻辑 CPU 数、构建标记、crate 版本及被测配置。
`resources.cpu_seconds` 是服务端进程累计 CPU 秒，`rss_bytes` 是当前驻留内存，
`peak_rss_bytes` 是该进程生命周期内的峰值驻留内存。它们不包含独立客户端进程。
Windows 用隐藏的 PowerShell 辅助进程读取指定 PID；Linux 使用 `/proc` 和
`getconf CLK_TCK`。资源查询在阻塞任务中执行，位于业务测量阶段之外。查询不可用时
`resources` 为 `null`，原因写入 `resource_error`，不能将其解释为零开销。

可以用两个阶段 CPU 秒差除以相邻快照 `elapsed_seconds` 差，再乘以 100 估计单核
口径 CPU 利用率；多核情况下可以超过 100%。资源采样窗口包含采样请求和阶段切换的
开销，尤其不能用极短冒烟测试计算稳定 CPU 利用率。接入后的 RSS 增量除以连接数
只能估计本次进程的内存增量，不是每条会话的精确对象大小。峰值不会随每次客户端
运行重置；需要独立峰值时重启服务端。清理后 RSS 不下降也可能是分配器保留内存，
不能单凭这一点判定泄漏。

The report separates requested/ready connections, successful latency samples,
expected deliveries, confirmed closes, and cleanup completion. Null percentiles
mean no successful samples. Failed runs must not be compared as successful results.
Resource snapshots refer to the server PID. CPU seconds are cumulative; RSS is
current and peak RSS is process-lifetime high water. Sampling failures remain
explicit. Snapshot windows include control overhead, and retained allocator memory
after cleanup is not by itself evidence of a leak.

## 基线实验与验证 / Baseline procedure and validation

先按 100、1000、5000、10000 个连接逐级运行，保持相同硬件、release 构建、负载和
服务端配置，每组至少重复三次。记录 Git revision、`rustc -Vv`、CPU／内存、OS、
客户端和服务端拓扑、文件描述符上限、可用临时端口范围及其他机器负载。正式比较时
让负载生成器运行在另一台机器上，并单独观察生成器 CPU 和网络是否饱和。

相同目标地址的临时端口和 TIME_WAIT 可能先于框架成为瓶颈；提高连接数前检查 OS
限制。暂不将慢消费者、重连风暴、TLS、集群路由或长期泄漏测试混进这三个基线场景。
这些应作为独立实验，避免混淆延迟和资源变化的来源。

普通 workspace 测试不会执行大规模压测。以下命令只运行本工具的小规模真实 socket
测试、接入失败清理测试和统计计算检查；CI 在 Windows/Linux 上运行同一组冒烟验证，
不设置耗时阈值，不把共享 runner 的结果当作性能基线：

```sh
cargo test -p rust-wing-axum --example capacity --locked
```

Start with progressively larger connection counts and repeat each fixed setup at
least three times. Record hardware, revision, compiler, OS limits, topology, and
generator utilization. OS ports/TIME_WAIT may become the limiting resource first.
Run the small correctness checks above separately from release-mode capacity runs;
shared CI runners do not establish production performance.

## Windows 本机实测 / Windows loopback results

2026-12-19 的 [36 次独立记录](./capacity-baseline.csv) 均完成。各档实际就绪数和确认关闭数
都等于请求数，累计建连 144,900 次，校验业务消息 2,898,000 次。每次结束时本地会话、
用户、托管传输和待清理路由均归零，入站拒绝、队列满断开及写入失败均为零。

下表每列取同组 3 次的中位数。P50、P95、P99 分别取各次分位数的中位数。
接入时间覆盖全部连接的握手和首次回显。接收率包含轮间等待，广播按接收者计数。
CPU 为全部就绪至测量结束之间的服务端进程 CPU 秒差，短窗口读数为零可能来自采样精度。
RSS 取测量结束时的值，峰值取清理后读取的进程历史峰值。

| 连接数 | 场景 | 接入 (s) | P50 / P95 / P99 (ms) | 接收/秒 | CPU (s) | RSS / 峰值 (MiB) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 100 | echo | 0.026 | 1.36 / 2.39 / 2.81 | 968 | 0.000 | 21.8 / 21.8 |
| 100 | broadcast | 0.008 | 1.35 / 2.25 / 2.59 | 968 | 0.016 | 21.4 / 21.5 |
| 100 | idle | 0.008 | — | — | 0.000 | 21.3 / 21.4 |
| 1,000 | echo | 0.090 | 12.93 / 22.74 / 24.82 | 7,483 | 0.250 | 146.5 / 146.5 |
| 1,000 | broadcast | 0.072 | 14.14 / 19.35 / 20.49 | 8,309 | 0.109 | 147.8 / 147.9 |
| 1,000 | idle | 0.095 | — | — | 0.000 | 145.8 / 145.9 |
| 5,000 | echo | 0.894 | 78.36 / 117.02 / 128.16 | 18,884 | 3.609 | 702.7 / 702.8 |
| 5,000 | broadcast | 0.917 | 86.28 / 125.99 / 133.01 | 21,633 | 7.375 | 704.7 / 704.8 |
| 5,000 | idle | 0.864 | — | — | 0.000 | 700.4 / 700.4 |
| 10,000 | echo | 2.418 | 161.23 / 234.79 / 253.19 | 22,756 | 4.828 | 1,392.3 / 1,392.4 |
| 10,000 | broadcast | 2.638 | 176.76 / 277.11 / 293.24 | 26,280 | 17.891 | 1,398.1 / 1,398.1 |
| 10,000 | idle | 2.635 | — | — | 0.000 | 1,387.7 / 1,387.8 |

1 万连接时，广播的接收率高于回显，同时服务端的 CPU 时间也更高。回显按每个请求的
往返时间计时，广播从协调器发令开始计时，两者的延迟不能直接用于比较服务端处理速度。
空闲场景仅保持 3 秒，未覆盖默认心跳周期。清理后 RSS 和单次分位数见 CSV。

All 36 runs reached the requested connection count and confirmed every close. Each cell
shows the median of three runs. CPU and memory refer to the server process. The client
and server shared a host, so the results include scheduling contention. The three-second
idle runs only measure how much memory open sockets occupy over that interval.

### 复现条件 / Reproduction

- 源码基于 `d2f691b`，包含本次核心修复和下述压测客户端修复。RustWing 0.0.1，
  `rustc 1.94.0 (4a4ef493e 2026-03-02)`，`x86_64-pc-windows-msvc`，LLVM 21.1.8，release。
- Windows 11 build 22631，Ryzen 7 7840HS，16 个逻辑处理器，系统可见物理内存约
  27.8 GiB。服务端和一个负载进程共享本机回环接口。机器还有日常后台负载，部分轮次
  与核心测试重叠，未单独测量负载进程的饱和程度。跨机部署需另测。
- 动态 TCP 端口为 49152–65535，其中 50000–50059 被系统保留。Windows 不使用
  Unix 的 `ulimit -n`。单个源地址连接同一目标的端口预算不足以测 10 万连接。
  未更改系统设置，也未外推 10 万连接的延迟或内存。

按文首命令构建，依次测试 100、1000、5000、10000 个连接。每档按 echo、broadcast、
idle 的顺序循环三次，每个场景重新启动服务端以重置峰值。下面以第一档的首次回显为例，
第二个终端使用第一个终端打印的实际端口，每次更换输出文件名。客户端退出后停止对应服务端。

```powershell
# Terminal 1
.\target\release\examples\capacity.exe server 127.0.0.1:0 10000

# Terminal 2
$env:RUST_WING_BENCH_INTERVAL_MS = '100'
$env:RUST_WING_BENCH_PAYLOAD_BYTES = '256'
$env:RUST_WING_BENCH_CONNECT_CONCURRENCY = '32'
$env:RUST_WING_BENCH_TIMEOUT_SECS = '10'
$base = Read-Host 'Server URL (ws://127.0.0.1:port)'
.\target\release\examples\capacity.exe echo $base 100 30 target\100-echo-1.json
```

预跑时，1,000 连接广播曾在第 9 轮报 `unexpected or duplicate reply`。接收任务轮询
通知后、读取 socket 前，另一任务可能已经发起下一轮广播。压测客户端现在只允许尚未
处理该轮通知的非发起者补读一次广播预期，仍检查轮次、内容和重复接收。修复后从 100
连接重新测量，表内未混入预跑数据。

### 核心资源释放 / Core cleanup checks

[核心负载测试](../rust-wing-core/tests/load.rs) 使用内存路由和有界写队列，独立于上述 WS 基线。
下列命令包含默认跳过的五分钟测试。

```sh
cargo test --locked -p rust-wing-core --test load -- --include-ignored
```

- 慢消费者测试让 512 个会话中的一半停止读取容量为 1 的队列。第二次广播只移除积压的
  256 个会话，其余会话正常接收。
- 重连测试让 64 个用户各自并发接入同一客户端两次，共 16 轮、2,048 次接入。每轮只保留
  64 个活跃会话，逐条核对路由标识和广播内容。
- 持续运行测试历时约 301 秒。每 5 秒广播一次，64 个会话续期，另 64 个注销后重新接入。
  60 轮共完成 3,840 次重建，每轮结束时均有 128 个会话和 128 条路由。

三项测试都检查最后一个应用句柄释放后队列发送端已关闭，结束时会话、用户、托管传输、
待清理项和实际在线路由均归零。五分钟结果覆盖多个默认路由周期，长期内存趋势仍需单独观测。
