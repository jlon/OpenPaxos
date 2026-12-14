# OpenPaxos

[English](README.md) | **简体中文** | [日本語](README.ja.md) | [한국어](README.ko.md) | [Español](README.es.md) | [Deutsch](README.de.md) | [Français](README.fr.md)

Rust 编写的 Multi-Paxos 共识库。你提供存储、状态机和网络，它负责共识。

- `#![forbid(unsafe_code)]`，Rust 1.85+
- 协议引擎零 I/O（`openpaxos-engine` 仅依赖 `openpaxos-types`），可同步确定性模拟
- 同时支持单组 `Paxos<C>` 与多分片 `MultiPaxos<G, C>`（跨组 WAL 单次 `fsync`、空闲组休眠）
- 支持 Flexible Paxos 非对称读写仲裁、0-RTT Leader Lease Read、Follower 线性一致读、Joint Consensus、Pre-Vote 与 Leader Transfer
- 开源许可：MIT

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/architecture-dark.svg">
  <img alt="OpenPaxos Architecture" src="docs/assets/architecture-light.svg" width="100%">
</picture>

## 安装

```toml
[dependencies]
openpaxos = "0.1"
# 需要多共识组宿主时开启 multi：
# openpaxos = { version = "0.1", features = ["multi"] }

[dev-dependencies]
# 需要 StorageSuite / NetworkSuite / 线性一致性检验器时开启 testing：
openpaxos = { version = "0.1", features = ["testing"] }
```

## 快速开始

### 单组读写

```rust
use openpaxos::prelude::*;
use std::collections::BTreeMap;

declare_paxos_types! {
    Kv { NodeId = u64, Node = String, Cmd = (String, u64) }
}

async fn run<L, S, N>(log: L, sm: S, net: N) -> Result<(), Box<dyn std::error::Error>>
where
    L: LogStore<Kv>,
    S: StateMachine<Kv>,
    S::SnapshotData: serde::Serialize + serde::de::DeserializeOwned,
    N: Network<Kv>,
{
    let cfg = Config {
        enable_lease_read: true,
        enable_follower_read: true,
        ..Config::default()
    };

    // Paxos<Kv> 类型擦除且可 Clone，可直接放入业务 handler 并发调用
    let node = Paxos::start(1u64, cfg, log, sm, net).await?;

    // 空集群自举：写下索引 1 的初始成员表，由首次选举决定
    let members = BTreeMap::from([
        (1u64, "127.0.0.1:7001".to_owned()),
        (2u64, "127.0.0.1:7002".to_owned()),
        (3u64, "127.0.0.1:7003".to_owned()),
    ]);
    node.initialize(members).await?;

    // 写：入口自动做 Group Commit 合并
    let r = node
        .client_write_one(("a".to_owned(), 1), RespondWhen::Applied)
        .await?;
    println!("committed at index {}", r.first_index);

    // 线性一致读：本地状态机追平到 read.index 后读取即可
    let read = node.read_index().await?;
    println!("read index = {}", read.index);

    // 导出 Prometheus 文本指标
    let _prom = node.metrics().to_prometheus(node.id());

    node.shutdown().await;
    Ok(())
}
```

### 非对称读写仲裁（Flexible Paxos）

Multi-Paxos 不要求读写都走多数派，只需读仲裁与写仲裁相交（`R + W > N`）。以 5 节点 2 写 4 读为例：

```rust
use openpaxos::prelude::*;
use std::collections::BTreeMap;

declare_paxos_types! {
    FlexKv { NodeId = u64, Node = String, Cmd = String }
}

async fn bootstrap_2w4r(node: &Paxos<FlexKv>) -> Result<(), Box<dyn std::error::Error>> {
    let voters: BTreeMap<u64, String> = (1..=5).map(|i| (i, format!("node-{i}"))).collect();
    let ids: Vec<u64> = voters.keys().copied().collect();

    let quorum = BothQuorums::Single {
        read: QuorumRule::Explicit(Explicit::new(ids.clone(), 4)?),
        write: QuorumRule::Explicit(Explicit::new(ids, 2)?),
    };
    let config = ClusterConfig::<FlexKv>::new(voters, quorum)?;
    node.bootstrap(config).await?;
    Ok(())
}
```

### 多共识组（Multi-Paxos-Group）

单进程用固定数量分片驱动任意数量共识组，跨组写合并到同一次 WAL `fsync`，空闲组自动挂起心跳：

```rust
use openpaxos::multi::adapters::{MemMultiLog, MemMultiNet, MemMultiSm, MultiWire};
use openpaxos::multi::{MultiConfig, MultiPaxos};
use openpaxos::prelude::*;
use std::collections::BTreeMap;

declare_paxos_types! {
    ShardKv { NodeId = u64, Node = String, Cmd = (String, u64) }
}

async fn run_multi() -> Result<(), Box<dyn std::error::Error>> {
    let wire = MultiWire::<u64, ShardKv>::new();
    let host_cfg = MultiConfig {
        num_shards: 4,
        enable_hibernation: true,
        ..MultiConfig::default()
    };

    // 磁盘持久化与真实网络见 WalMultiLog::open / TcpMultiNet::bind_authenticated
    let host = MultiPaxos::<u64, ShardKv>::start(
        1,
        host_cfg,
        MemMultiLog::new(),
        MemMultiSm::new(),
        MemMultiNet::new(wire, 1),
    )
    .await?;

    let members = BTreeMap::from([(1u64, "n1".to_owned())]);
    host.add_and_initialize_group(101, Config::default(), members).await?;

    host.client_write_one(101, ("k".to_owned(), 42), RespondWhen::Applied).await?;
    host.remove_group(101).await?;
    host.shutdown().await;
    Ok(())
}
```

### 运行仓库示例与运维工具

```bash
# 三节点内存 KV
cargo run -p kv-mem

# 三节点真实 TCP + 分段磁盘 WAL (fsync) KV
cargo run -p kv-tcp

# 基准测试（引擎 / 内存 / Lease Read / TCP+WAL / 64 组 Multi-Paxos）
cargo run --release -p openpaxos-bench

# 离线 WAL 巡检与多数派永久丢失时的单节点强制恢复
cargo run -p openpaxos-walstore --bin wal_admin -- inspect /path/to/wal
cargo run -p openpaxos-walstore --bin wal_admin -- force-single /path/to/wal 1 127.0.0.1:7001
```

## 接入三个 trait

| trait | 职责 | 契约文档 |
|---|---|---|
| `LogStore` / `LogReader` | 单批原子写（追加、截断、压缩）与范围读 | [docs/API.md](docs/API.md) §3 |
| `StateMachine` | `apply`、异步建快照（`+ 'static`）与安装快照 | [docs/API.md](docs/API.md) §4 |
| `Network` / `NetworkClient` / `NetworkListener` | 点对点发送与入站接收 `(from, Message)` | [docs/API.md](docs/API.md) §5 |

自定义实现接入业务前，建议先跑 `openpaxos::testing` 里的 `StorageSuite` 和 `NetworkSuite`。

接入时容易踩到的三件事：

1. `build_snapshot` 要求返回 `+ 'static`（建快照与 `apply` 并发执行），不能直接写成 `async fn`，需先取走数据或句柄再返回 `async move { ... }`。
2. `RespondWhen::Applied` 只保证 leader 本地已应用，不保证 follower；跨节点写后读请走 leader 或先调 `read_index()`。
3. 写超时（`ClientWriteError::Timeout`）不代表失败，leader 可能在提交后发回执前崩溃，业务侧需靠幂等键去重；非 leader 写返回 `ForwardToLeader(Option<NodeId>)`，由调用方按自身路由表转发。

## Crate 结构

| crate | 说明 | I/O |
|---|---|---|
| `openpaxos` | 门面 crate，重新导出 `Paxos`、`prelude`、`declare_paxos_types!`，以及可选 `multi` / `testing` | 无 |
| `openpaxos-types` | 核心 trait 与类型、`Ballot`、`ClusterConfig`、`QuorumRule`、`wire::WireEnvelope`、`auth`（SHA-256 / HMAC-SHA256） | 无 |
| `openpaxos-engine` | 纯状态机 `Engine::handle(Event) -> Actions`（CI 通过 `cargo tree` 强制零额外依赖） | 无 |
| `openpaxos-core` | 并发运行时：`LogWorker`（WAL 批合并）、`SmWorker`（`spawn_blocking` 快照编解码）、双车道控制优先 `PeerWorker`、`LogCache`、`tracing` 与 Prometheus 指标 | 有 |
| `openpaxos-runtime` | `Paxos<C>` 门面实现 | 有 |
| `openpaxos-multi` | 多组宿主：分片调度、分段跨组 `WalMultiLog`、多路复用 `TcpMultiNet`、空闲休眠 | 有 |
| `openpaxos-testing` | `StorageSuite`、`NetworkSuite`、确定性模拟器、Herlihy-Wing 线性一致性检验器 | 有 |
| `openpaxos-memstore` | 内存参考存储与状态机 | 无磁盘 |
| `openpaxos-walstore` | 分段磁盘 `WalLog`（24B 稀疏偏移索引、`pread`、严格前缀 O(1) 删段、CRC32 尾帧截断）、分块 `SnapshotStore`、`wal_admin` CLI | 有 |
| `kv-mem` / `kv-tcp` / `openpaxos-bench` | 可运行示例、多 OS 进程 `SIGKILL` 混沌测试与基准套件 | 有 |

## 与 Raft 的主要差异

| | Raft | Multi-Paxos（OpenPaxos） |
|---|---|---|
| 读写仲裁 | 读写均为多数派 | 只需读写相交（`R + W > N`） |
| 选主约束 | 候选者必须持有最新已提交日志 | 任意 voter 可竞选，收齐 `Promise` 后同步权威后缀 |
| 日志后缀 | 按 entry 记录 term | 单 `accepted_ballot`，新 leader 用 `AcceptSync` 重写未决定后缀 |
| 成员变更 | Joint Consensus | Joint Consensus |

## 基准数据

Apple Silicon macOS（本地 APFS 真实 `fsync`），`cargo run --release -p openpaxos-bench`：

| 场景 | 吞吐 | 延迟 / 备注 |
|---|---|---|
| 纯引擎 3 节点完整提交（50,000 次） | 1,159,330 commits/s | 863 ns/commit（216 ns/event） |
| 3 节点内存 Group Commit（64 并发） | 647,680 ops/s | 18.1x vs 串行，P50 92.8µs |
| 3 节点内存 ReadProbe 线性读（64 并发） | 731,756 QPS | P50 82.2µs |
| 3 节点内存 0-RTT Lease Read（64 并发） | 2,288,200 QPS | P50 26.6µs，P99 58.5µs |
| 3 节点 TCP + 分段 WAL `fsync`（64 并发） | 2,822 ops/s | 48.8x vs 单连接 58 ops/s |
| 64 组 Multi-Paxos TCP + 跨组 WAL `fsync`（4 分片） | 3,285 ops/s | 跨组 WAL 合并 68.5x，P50 19.1ms，P99 22.3ms |

## 测试与检查

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --no-deps
cargo tree -p openpaxos-engine -e normal
cargo test --workspace --all-features
cargo test -p openpaxos-testing --release --test sim -- --ignored --nocapture
```

当前基线：195 passed / 0 failed / 2 ignored（含 3 进程 `SIGKILL` 强杀重启与 320 并发 Soak 线性一致性测试；10,000 种子确定性模拟 0.71s 通过，0 不变式违例）。

## 文档

- [docs/DESIGN.md](docs/DESIGN.md) — 架构、安全不变式（I1–I13）、设计决策（D1–D13）与实现记录（R1–R33）
- [docs/PROTOCOL.md](docs/PROTOCOL.md) — 消息协议、安全性证明要点与故障语义
- [docs/API.md](docs/API.md) — Trait 契约与错误语义
- [CONTRIBUTING.md](CONTRIBUTING.md) — 发布顺序、CI 门禁与契约套件

## 许可

[MIT](LICENSE)
