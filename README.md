# OpenPaxos

**English** | [简体中文](README.zh-CN.md) | [日本語](README.ja.md) | [한국어](README.ko.md) | [Español](README.es.md) | [Deutsch](README.de.md) | [Français](README.fr.md)

A Multi-Paxos consensus toolkit in Rust. You bring storage, state machine, and network; it runs consensus.

- `#![forbid(unsafe_code)]`, Rust 1.85+
- Zero-I/O protocol engine (`openpaxos-engine` depends only on `openpaxos-types`), tested with deterministic simulation
- Single-group `Paxos<C>` and sharded `MultiPaxos<G, C>` (cross-group WAL coalescing to a single `fsync`, idle group hibernation)
- Flexible Paxos asymmetric read/write quorums (`R + W > N`), 0-RTT Leader Lease Read, Follower linearizable read, Joint Consensus, Pre-Vote, and Leader Transfer
- License: MIT

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/architecture-dark.svg">
  <img alt="OpenPaxos Architecture" src="docs/assets/architecture-light.svg" width="100%">
</picture>

## Installation

```toml
[dependencies]
openpaxos = "0.1"
# Enable Multi-Paxos-Group host:
# openpaxos = { version = "0.1", features = ["multi"] }

[dev-dependencies]
# Enable StorageSuite, NetworkSuite, and linearizability checker:
openpaxos = { version = "0.1", features = ["testing"] }
```

## Quick Start

### Single-group read and write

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

    // Paxos<Kv> is type-erased and cheaply cloneable across async handlers
    let node = Paxos::start(1u64, cfg, log, sm, net).await?;

    // Bootstrap an empty cluster at log index 1
    let members = BTreeMap::from([
        (1u64, "127.0.0.1:7001".to_owned()),
        (2u64, "127.0.0.1:7002".to_owned()),
        (3u64, "127.0.0.1:7003".to_owned()),
    ]);
    node.initialize(members).await?;

    // Write (concurrent calls are automatically group-committed)
    let r = node
        .client_write_one(("a".to_owned(), 1), RespondWhen::Applied)
        .await?;
    println!("committed at index {}", r.first_index);

    // Linearizable read: wait until local state machine applies >= read.index
    let read = node.read_index().await?;
    println!("read index = {}", read.index);

    // Prometheus text exposition
    let _prom = node.metrics().to_prometheus(node.id());

    node.shutdown().await;
    Ok(())
}
```

### Asymmetric quorums (Flexible Paxos)

Multi-Paxos only requires read and write quorums to intersect (`R + W > N`). Example for 5 voters with write quorum 2 and read quorum 4:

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

### Multi-Paxos-Group

Host arbitrary consensus groups on a fixed shard pool with cross-group WAL batching and idle hibernation:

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

    // For persistent storage and real TCP, use WalMultiLog::open and TcpMultiNet::bind_authenticated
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

### Running examples and ops CLI

```bash
# Three-node in-memory KV cluster
cargo run -p kv-mem

# Three-node real TCP + segmented WAL (fsync) KV cluster
cargo run -p kv-tcp

# Benchmarks (engine, memory, lease read, TCP+WAL, 64-group Multi-Paxos)
cargo run --release -p openpaxos-bench

# Offline WAL inspection and single-node disaster recovery CLI
cargo run -p openpaxos-walstore --bin wal_admin -- inspect /path/to/wal
cargo run -p openpaxos-walstore --bin wal_admin -- force-single /path/to/wal 1 127.0.0.1:7001
```

## Implementing the three traits

| Trait | Responsibility | Contract |
|---|---|---|
| `LogStore` / `LogReader` | Atomic batch writes (append, truncate, purge) and range reads | [docs/API.md](docs/API.md) §3 |
| `StateMachine` | `apply`, async snapshot build (`+ 'static`), snapshot install | [docs/API.md](docs/API.md) §4 |
| `Network` / `NetworkClient` / `NetworkListener` | Point-to-point send and inbound `(from, Message)` receive | [docs/API.md](docs/API.md) §5 |

Run `StorageSuite` and `NetworkSuite` from `openpaxos::testing` against custom implementations before wiring application logic.

Three semantics to watch out for:

1. `build_snapshot` requires a `+ 'static` future so snapshot creation runs concurrently with `apply`. Do not write it as `async fn`; capture owned handles/data first and return `async move { ... }`.
2. `RespondWhen::Applied` guarantees only that the leader has applied the entry. For cross-node read-after-write, read from the leader or call `read_index()` first.
3. `ClientWriteError::Timeout` means the write may still have committed (e.g., leader crashed before replying). Deduplicate retries with application-level idempotency keys. Writes to a non-leader return `ForwardToLeader(Option<NodeId>)`.

## Workspace Crates

| Crate | Role | I/O |
|---|---|---|
| `openpaxos` | Facade crate re-exporting `Paxos`, `prelude`, `declare_paxos_types!`, optional `multi` and `testing` | No |
| `openpaxos-types` | Public traits/types, `Ballot`, `ClusterConfig`, `QuorumRule`, `wire::WireEnvelope`, `auth` (SHA-256 / HMAC-SHA256) | No |
| `openpaxos-engine` | Pure state machine `Engine::handle(Event) -> Actions` (CI-enforced zero extra deps) | No |
| `openpaxos-core` | Async runtime: `LogWorker` (WAL coalescing), `SmWorker` (`spawn_blocking` snapshot codec), 2-lane control-priority `PeerWorker`, `LogCache`, `tracing`, Prometheus | Yes |
| `openpaxos-runtime` | Type-erased `Paxos<C>` facade implementation | Yes |
| `openpaxos-multi` | Multi-group host: sharded pollers, segmented cross-group `WalMultiLog`, multiplexed `TcpMultiNet`, group hibernation | Yes |
| `openpaxos-testing` | `StorageSuite`, `NetworkSuite`, deterministic simulator, Herlihy-Wing linearizability verifier | Yes |
| `openpaxos-memstore` | In-memory reference store and state machine | No disk |
| `openpaxos-walstore` | Segmented `WalLog` (24B offset index, lock-free `pread`, prefix O(1) segment GC, CRC32 torn-tail recovery), chunked `SnapshotStore`, `wal_admin` CLI | Yes |
| `kv-mem` / `kv-tcp` / `openpaxos-bench` | Runnable examples, multi-process `SIGKILL` chaos tests, and benchmarks | Yes |

## Multi-Paxos vs Raft

| | Raft | Multi-Paxos (OpenPaxos) |
|---|---|---|
| Quorums | Majority for both reads and writes | Any intersecting read/write quorums (`R + W > N`) |
| Election | Candidate must hold all committed entries | Any voter can run; gathers `Promise` quorum and adopts authoritative suffix |
| Log suffix | Per-entry term | Single `accepted_ballot`; new leader reconciles suffix via `AcceptSync` |
| Membership | Joint Consensus | Joint Consensus |

## Benchmarks

Measured on Apple Silicon macOS (local APFS `fsync`) with `cargo run --release -p openpaxos-bench`:

| Workload | Throughput | Latency / Notes |
|---|---|---|
| Pure engine 3-node full commit (50,000 commits) | 1,159,330 commits/s | 863 ns/commit (216 ns/event) |
| 3-node Mem Group Commit (64 clients) | 647,680 ops/s | 18.1x vs sequential, P50 92.8µs |
| 3-node Mem ReadProbe ReadIndex (64 clients) | 731,756 QPS | P50 82.2µs |
| 3-node Mem 0-RTT Lease Read (64 clients) | 2,288,200 QPS | P50 26.6µs, P99 58.5µs |
| 3-node TCP + Segmented WAL `fsync` (64 clients) | 2,822 ops/s | 48.8x vs single client (58 ops/s) |
| 64-group Multi-Paxos TCP + Cross-Group WAL `fsync` (4 shards) | 3,285 ops/s | 68.5x WAL coalescing, P50 19.1ms, P99 22.3ms |

## Testing and Verification

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --no-deps
cargo tree -p openpaxos-engine -e normal
cargo test --workspace --all-features
cargo test -p openpaxos-testing --release --test sim -- --ignored --nocapture
```

Baseline: 195 passed / 0 failed / 2 ignored (includes 3-OS-process `SIGKILL` crash-recovery and 320-op concurrent soak linearizability tests; 10,000-seed deterministic simulation passes in 0.71s with 0 invariant violations).

## Documentation

- [docs/DESIGN.md](docs/DESIGN.md) — Architecture, safety invariants (I1–I13), design decisions (D1–D13), and implementation notes (R1–R33)
- [docs/PROTOCOL.md](docs/PROTOCOL.md) — Message protocol, safety proof sketch, and fault semantics
- [docs/API.md](docs/API.md) — Trait contracts and error semantics
- [CONTRIBUTING.md](CONTRIBUTING.md) — Release ordering, CI gates, and contract test suites

## License

[MIT](LICENSE)
