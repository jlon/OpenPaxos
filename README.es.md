# OpenPaxos

[English](README.md) | [简体中文](README.zh-CN.md) | [日本語](README.ja.md) | [한국어](README.ko.md) | **Español** | [Deutsch](README.de.md) | [Français](README.fr.md)

Biblioteca de consenso Multi-Paxos en Rust. Tú aportas el almacenamiento, la máquina de estados y la red; la librería gestiona el consenso.

- `#![forbid(unsafe_code)]`, Rust 1.85+
- Motor de protocolo sin I/O (`openpaxos-engine` depende únicamente de `openpaxos-types`), verificado con simulación determinista
- Soporte para grupo único `Paxos<C>` y host particionado `MultiPaxos<G, C>` (WAL compartido entre grupos con un único `fsync`, hibernación de grupos inactivos)
- Quórums asimétricos de Flexible Paxos (`R + W > N`), 0-RTT Leader Lease Read, lecturas linealizables en seguidores, Joint Consensus, Pre-Vote y Leader Transfer
- Licencia: MIT

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/architecture-dark.svg">
  <img alt="OpenPaxos Architecture" src="docs/assets/architecture-light.svg" width="100%">
</picture>

## Instalación

```toml
[dependencies]
openpaxos = "0.1"
# Para habilitar el host Multi-Paxos-Group:
# openpaxos = { version = "0.1", features = ["multi"] }

[dev-dependencies]
# Para StorageSuite, NetworkSuite y verificador de linealizabilidad:
openpaxos = { version = "0.1", features = ["testing"] }
```

## Inicio rápido

### Lectura y escritura en un solo grupo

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

### Quórums asimétricos (Flexible Paxos)

Multi-Paxos solo exige que los quórums de lectura y escritura se intersequen (`R + W > N`). Ejemplo con 5 nodos, escritura 2 y lectura 4:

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

    // En producción: WalMultiLog::open y TcpMultiNet::bind_authenticated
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

### Ejemplos y CLI de operaciones

```bash
cargo run -p kv-mem
cargo run -p kv-tcp
cargo run --release -p openpaxos-bench
cargo run -p openpaxos-walstore --bin wal_admin -- inspect /path/to/wal
cargo run -p openpaxos-walstore --bin wal_admin -- force-single /path/to/wal 1 127.0.0.1:7001
```

## Los tres traits

| Trait | Responsabilidad | Contrato |
|---|---|---|
| `LogStore` / `LogReader` | Escritura atómica por lote (append, truncate, purge) y lectura por rango | [docs/API.md](docs/API.md) §3 |
| `StateMachine` | `apply`, creación asíncrona de snapshot (`+ 'static`) e instalación | [docs/API.md](docs/API.md) §4 |
| `Network` / `NetworkClient` / `NetworkListener` | Envío punto a punto y recepción `(from, Message)` | [docs/API.md](docs/API.md) §5 |

Ejecuta `StorageSuite` y `NetworkSuite` (`openpaxos::testing`) sobre tus implementaciones antes de integrar la lógica de negocio.

## Benchmarks

Medidos en Apple Silicon macOS (APFS `fsync` real) con `cargo run --release -p openpaxos-bench`:

| Escenario | Rendimiento | Latencia / Notas |
|---|---|---|
| Motor puro 3 nodos (50,000 commits) | 1,159,330 commits/s | 863 ns/commit (216 ns/event) |
| 3 nodos Mem Group Commit (64 clientes) | 647,680 ops/s | 18.1x vs secuencial, P50 92.8µs |
| 3 nodos Mem ReadProbe (64 clientes) | 731,756 QPS | P50 82.2µs |
| 3 nodos Mem 0-RTT Lease Read (64 clientes) | 2,288,200 QPS | P50 26.6µs, P99 58.5µs |
| 3 nodos TCP + WAL segmentado `fsync` (64 clientes) | 2,822 ops/s | 48.8x vs cliente único (58 ops/s) |
| 64 grupos Multi-Paxos TCP + WAL compartido `fsync` (4 shards) | 3,285 ops/s | Agrupación WAL 68.5x, P50 19.1ms, P99 22.3ms |

## Verificación

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --no-deps
cargo tree -p openpaxos-engine -e normal
cargo test --workspace --all-features
cargo test -p openpaxos-testing --release --test sim -- --ignored --nocapture
```

## Licencia

[MIT](LICENSE)
