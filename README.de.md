# OpenPaxos

[English](README.md) | [简体中文](README.zh-CN.md) | [日本語](README.ja.md) | [한국어](README.ko.md) | [Español](README.es.md) | **Deutsch** | [Français](README.fr.md)

Ein Multi-Paxos-Konsens-Toolkit in Rust. Du stellst Storage, State Machine und Netzwerk bereit; die Bibliothek übernimmt den Konsens.

- `#![forbid(unsafe_code)]`, Rust 1.85+
- I/O-freie Protokoll-Engine (`openpaxos-engine` hängt ausschließlich von `openpaxos-types` ab) mit deterministischer Simulation
- Einzelgruppen-Fassade `Paxos<C>` und geshardeter Host `MultiPaxos<G, C>` (gruppenübergreifendes WAL-Batching mit einem `fsync`, Hibernation für inaktive Gruppen)
- Asymmetrische Flexible-Paxos-Quoren (`R + W > N`), 0-RTT Leader Lease Read, linearisierbare Follower-Reads, Joint Consensus, Pre-Vote und Leader Transfer
- Lizenz: MIT

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/architecture-dark.svg">
  <img alt="OpenPaxos Architecture" src="docs/assets/architecture-light.svg" width="100%">
</picture>

## Installation

```toml
[dependencies]
openpaxos = "0.1"
# Multi-Paxos-Group-Host aktivieren:
# openpaxos = { version = "0.1", features = ["multi"] }

[dev-dependencies]
# StorageSuite, NetworkSuite und Linearizability-Prüfer aktivieren:
openpaxos = { version = "0.1", features = ["testing"] }
```

## Schnellstart

### Schreiben und Lesen in einer Gruppe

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

    let node = Paxos::start(1u64, cfg, log, sm, net).await?;

    let members = BTreeMap::from([
        (1u64, "127.0.0.1:7001".to_owned()),
        (2u64, "127.0.0.1:7002".to_owned()),
        (3u64, "127.0.0.1:7003".to_owned()),
    ]);
    node.initialize(members).await?;

    let r = node
        .client_write_one(("a".to_owned(), 1), RespondWhen::Applied)
        .await?;
    println!("committed at index {}", r.first_index);

    let read = node.read_index().await?;
    println!("read index = {}", read.index);

    let _prom = node.metrics().to_prometheus(node.id());

    node.shutdown().await;
    Ok(())
}
```

### Asymmetrische Quoren (Flexible Paxos)

Bei Multi-Paxos müssen sich lediglich Lese- und Schreibquorum überschneiden (`R + W > N`). Beispiel für 5 Knoten mit Schreibquorum 2 und Lesequorum 4:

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

    // Für Persistenz und TCP: WalMultiLog::open und TcpMultiNet::bind_authenticated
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

### Beispiele und Ops-CLI ausführen

```bash
cargo run -p kv-mem
cargo run -p kv-tcp
cargo run --release -p openpaxos-bench
cargo run -p openpaxos-walstore --bin wal_admin -- inspect /path/to/wal
cargo run -p openpaxos-walstore --bin wal_admin -- force-single /path/to/wal 1 127.0.0.1:7001
```

## Die drei Traits

| Trait | Aufgabe | Spezifikation |
|---|---|---|
| `LogStore` / `LogReader` | Atomare Batch-Writes (Append, Truncate, Purge) und Bereichs-Reads | [docs/API.md](docs/API.md) §3 |
| `StateMachine` | `apply`, asynchroner Snapshot-Aufbau (`+ 'static`), Installation | [docs/API.md](docs/API.md) §4 |
| `Network` / `NetworkClient` / `NetworkListener` | Punkt-zu-Punkt-Versand und `(from, Message)`-Empfang | [docs/API.md](docs/API.md) §5 |

Eigene Implementierungen sollten vor dem Produktiveinsatz die Testsuiten `StorageSuite` und `NetworkSuite` (`openpaxos::testing`) bestehen.

## Benchmarks

Gemessen auf Apple Silicon macOS (lokales APFS `fsync`) mit `cargo run --release -p openpaxos-bench`:

| Szenario | Durchsatz | Latenz / Hinweis |
|---|---|---|
| Reine Engine 3 Knoten (50.000 Commits) | 1.159.330 commits/s | 863 ns/commit (216 ns/event) |
| 3 Knoten Mem Group Commit (64 Clients) | 647.680 ops/s | 18,1x vs. sequenziell, P50 92,8µs |
| 3 Knoten Mem ReadProbe (64 Clients) | 731.756 QPS | P50 82,2µs |
| 3 Knoten Mem 0-RTT Lease Read (64 Clients) | 2.288.200 QPS | P50 26,6µs, P99 58,5µs |
| 3 Knoten TCP + segmentiertes WAL `fsync` (64 Clients) | 2.822 ops/s | 48,8x vs. Einzel-Client (58 ops/s) |
| 64 Gruppen Multi-Paxos TCP + WAL `fsync` (4 Shards) | 3.285 ops/s | 68,5x WAL-Batching, P50 19,1ms, P99 22,3ms |

## Tests und Prüfungen

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --no-deps
cargo tree -p openpaxos-engine -e normal
cargo test --workspace --all-features
cargo test -p openpaxos-testing --release --test sim -- --ignored --nocapture
```

## Lizenz

[MIT](LICENSE)
