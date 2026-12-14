# OpenPaxos

[English](README.md) | [简体中文](README.zh-CN.md) | [日本語](README.ja.md) | [한국어](README.ko.md) | [Español](README.es.md) | [Deutsch](README.de.md) | **Français**

Boîte à outils de consensus Multi-Paxos en Rust. Vous fournissez le stockage, la machine à états et le réseau ; la bibliothèque gère le consensus.

- `#![forbid(unsafe_code)]`, Rust 1.85+
- Moteur de protocole sans I/O (`openpaxos-engine` dépend uniquement de `openpaxos-types`), vérifié par simulation déterministe
- Façade mono-groupe `Paxos<C>` et hôte partitionné `MultiPaxos<G, C>` (WAL mutualisé inter-groupes avec un seul `fsync`, mise en veille des groupes inactifs)
- Quorums asymétriques Flexible Paxos (`R + W > N`), 0-RTT Leader Lease Read, lectures linéarisables sur les followers, Joint Consensus, Pre-Vote et Leader Transfer
- Licence : MIT

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/architecture-dark.svg">
  <img alt="OpenPaxos Architecture" src="docs/assets/architecture-light.svg" width="100%">
</picture>

## Installation

```toml
[dependencies]
openpaxos = "0.1"
# Activer l'hôte Multi-Paxos-Group :
# openpaxos = { version = "0.1", features = ["multi"] }

[dev-dependencies]
# Activer StorageSuite, NetworkSuite et le vérificateur de linéarisabilité :
openpaxos = { version = "0.1", features = ["testing"] }
```

## Démarrage rapide

### Lecture et écriture sur un groupe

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

### Quorums asymétriques (Flexible Paxos)

Multi-Paxos exige seulement l'intersection des quorums de lecture et d'écriture (`R + W > N`). Exemple sur 5 nœuds avec quorum d'écriture 2 et quorum de lecture 4 :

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

    // En production : WalMultiLog::open et TcpMultiNet::bind_authenticated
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

### Exemples et CLI d'exploitation

```bash
cargo run -p kv-mem
cargo run -p kv-tcp
cargo run --release -p openpaxos-bench
cargo run -p openpaxos-walstore --bin wal_admin -- inspect /path/to/wal
cargo run -p openpaxos-walstore --bin wal_admin -- force-single /path/to/wal 1 127.0.0.1:7001
```

## Les trois traits

| Trait | Responsabilité | Contrat |
|---|---|---|
| `LogStore` / `LogReader` | Écriture atomique par lot (append, truncate, purge) et lecture par plage | [docs/API.md](docs/API.md) §3 |
| `StateMachine` | `apply`, construction asynchrone de snapshot (`+ 'static`), installation | [docs/API.md](docs/API.md) §4 |
| `Network` / `NetworkClient` / `NetworkListener` | Envoi point à point et réception `(from, Message)` | [docs/API.md](docs/API.md) §5 |

Exécutez `StorageSuite` et `NetworkSuite` (`openpaxos::testing`) sur vos implémentations avant de brancher la logique métier.

## Benchmarks

Mesurés sur Apple Silicon macOS (APFS `fsync` réel) avec `cargo run --release -p openpaxos-bench` :

| Scénario | Débit | Latence / Notes |
|---|---|---|
| Moteur pur 3 nœuds (50 000 commits) | 1 159 330 commits/s | 863 ns/commit (216 ns/event) |
| 3 nœuds Mem Group Commit (64 clients) | 647 680 ops/s | 18,1x vs séquentiel, P50 92,8µs |
| 3 nœuds Mem ReadProbe (64 clients) | 731 756 QPS | P50 82,2µs |
| 3 nœuds Mem 0-RTT Lease Read (64 clients) | 2 288 200 QPS | P50 26,6µs, P99 58,5µs |
| 3 nœuds TCP + WAL segmenté `fsync` (64 clients) | 2 822 ops/s | 48,8x vs client unique (58 ops/s) |
| 64 groupes Multi-Paxos TCP + WAL mutualisé `fsync` (4 shards) | 3 285 ops/s | Regroupement WAL 68,5x, P50 19,1ms, P99 22,3ms |

## Vérification

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --no-deps
cargo tree -p openpaxos-engine -e normal
cargo test --workspace --all-features
cargo test -p openpaxos-testing --release --test sim -- --ignored --nocapture
```

## Licence

[MIT](LICENSE)
