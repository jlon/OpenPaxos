# OpenPaxos

[English](README.md) | [简体中文](README.zh-CN.md) | [日本語](README.ja.md) | **한국어** | [Español](README.es.md) | [Deutsch](README.de.md) | [Français](README.fr.md)

Rust로 작성된 Multi-Paxos 합의 툴킷입니다. 스토리지, 상태 머신, 네트워크를 구현해 연결하면 합의를 처리합니다.

- `#![forbid(unsafe_code)]`, Rust 1.85+
- I/O가 전혀 없는 순수 프로토콜 엔진(`openpaxos-engine`은 `openpaxos-types`에만 의존) 및 결정론적 시뮬레이터
- 단일 그룹 `Paxos<C>` 및 샤딩 기반 `MultiPaxos<G, C>`(그룹 간 WAL 단일 `fsync` 병합, 유휴 그룹 휴면)
- Flexible Paxos 비대칭 읽기/쓰기 쿼럼(`R + W > N`), 0-RTT Leader Lease Read, Follower 선형화 읽기, Joint Consensus, Pre-Vote, Leader Transfer 지원
- 라이선스: MIT

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/architecture-dark.svg">
  <img alt="OpenPaxos Architecture" src="docs/assets/architecture-light.svg" width="100%">
</picture>

## 설치

```toml
[dependencies]
openpaxos = "0.1"
# Multi-Paxos-Group 호스트가 필요한 경우:
# openpaxos = { version = "0.1", features = ["multi"] }

[dev-dependencies]
# StorageSuite, NetworkSuite, 선형화 검증기가 필요한 경우:
openpaxos = { version = "0.1", features = ["testing"] }
```

## 빠른 시작

### 단일 그룹 읽기 및 쓰기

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

    // Paxos<Kv>는 타입이 소거되어 있으며 핸들러 간 가볍게 Clone 가능
    let node = Paxos::start(1u64, cfg, log, sm, net).await?;

    // 빈 클러스터를 로그 인덱스 1로 부트스트랩
    let members = BTreeMap::from([
        (1u64, "127.0.0.1:7001".to_owned()),
        (2u64, "127.0.0.1:7002".to_owned()),
        (3u64, "127.0.0.1:7003".to_owned()),
    ]);
    node.initialize(members).await?;

    // 쓰기(동시 요청은 자동으로 Group Commit 병합)
    let r = node
        .client_write_one(("a".to_owned(), 1), RespondWhen::Applied)
        .await?;
    println!("committed at index {}", r.first_index);

    // 선형화 읽기: 로컬 상태 머신이 read.index 이상 적용된 뒤 조회
    let read = node.read_index().await?;
    println!("read index = {}", read.index);

    // Prometheus 텍스트 메트릭 출력
    let _prom = node.metrics().to_prometheus(node.id());

    node.shutdown().await;
    Ok(())
}
```

### 비대칭 쿼럼 (Flexible Paxos)

Multi-Paxos는 읽기 쿼럼과 쓰기 쿼럼이 교차하기만 하면 됩니다(`R + W > N`). 5노드에서 쓰기 2 / 읽기 4 구성 예시:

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

고정 개수의 샤드 워커로 다수의 합의 그룹을 단일 프로세스에서 운영하며, 그룹 간 WAL 병합과 유휴 그룹 휴면을 지원합니다:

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

    // 디스크 영속화 및 실제 TCP는 WalMultiLog::open / TcpMultiNet::bind_authenticated 사용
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

### 예제 및 운영 CLI 실행

```bash
cargo run -p kv-mem
cargo run -p kv-tcp
cargo run --release -p openpaxos-bench
cargo run -p openpaxos-walstore --bin wal_admin -- inspect /path/to/wal
cargo run -p openpaxos-walstore --bin wal_admin -- force-single /path/to/wal 1 127.0.0.1:7001
```

## 구현할 3개의 트레이트

| 트레이트 | 역할 | 계약 문서 |
|---|---|---|
| `LogStore` / `LogReader` | 단일 배치 원자 쓰기(추가/잘라내기/삭제) 및 범위 읽기 | [docs/API.md](docs/API.md) §3 |
| `StateMachine` | `apply`, 비동기 스냅샷 생성(`+ 'static`), 설치 | [docs/API.md](docs/API.md) §4 |
| `Network` / `NetworkClient` / `NetworkListener` | 피어 전송 및 `(from, Message)` 수신 | [docs/API.md](docs/API.md) §5 |

커스텀 구현을 연결하기 전에 `openpaxos::testing`의 `StorageSuite`와 `NetworkSuite`로 먼저 검증하세요.

## 워크스페이스 크레이트

| 크레이트 | 역할 | I/O |
|---|---|---|
| `openpaxos` | 퍼사드(`Paxos`, `prelude`, `declare_paxos_types!`, `multi`, `testing` 재노출) | 없음 |
| `openpaxos-types` | 공개 타입/트레이트, `Ballot`, `ClusterConfig`, `QuorumRule`, `wire::WireEnvelope`, `auth`(SHA-256 / HMAC-SHA256) | 없음 |
| `openpaxos-engine` | 순수 상태 머신 `Engine::handle(Event) -> Actions` | 없음 |
| `openpaxos-core` | 비동기 런타임(`LogWorker`, `SmWorker`, 2레인 제어 우선 `PeerWorker`, `LogCache`, `tracing`, Prometheus) | 있음 |
| `openpaxos-runtime` | `Paxos<C>` 퍼사드 구현 | 있음 |
| `openpaxos-multi` | 멀티 그룹 호스트(샤드 폴러, 세그먼트 `WalMultiLog`, 멀티플렉스 `TcpMultiNet`, 유휴 휴면) | 있음 |
| `openpaxos-testing` | 계약 테스트 스위트, 결정론적 시뮬레이터, Herlihy-Wing 선형화 검증기 | 있음 |
| `openpaxos-memstore` | 인메모리 참조 구현 | 디스크 없음 |
| `openpaxos-walstore` | 세그먼트 `WalLog`(24B 인덱스, `pread`, O(1) 세그먼트 회수), 청크 `SnapshotStore`, `wal_admin` CLI | 있음 |
| `kv-mem` / `kv-tcp` / `openpaxos-bench` | 실행 예제, 멀티 프로세스 `SIGKILL` 카오스 테스트, 벤치마크 | 있음 |

## 벤치마크

Apple Silicon macOS(로컬 APFS 실제 `fsync`), `cargo run --release -p openpaxos-bench`:

| 워크로드 | 처리량 | 지연 / 비고 |
|---|---|---|
| 순수 엔진 3노드 전체 커밋 (50,000회) | 1,159,330 commits/s | 863 ns/commit (216 ns/event) |
| 3노드 Mem Group Commit (64 동시) | 647,680 ops/s | 순차 대비 18.1x, P50 92.8µs |
| 3노드 Mem ReadProbe 읽기 (64 동시) | 731,756 QPS | P50 82.2µs |
| 3노드 Mem 0-RTT Lease Read (64 동시) | 2,288,200 QPS | P50 26.6µs, P99 58.5µs |
| 3노드 TCP + 세그먼트 WAL `fsync` (64 동시) | 2,822 ops/s | 단일 클라이언트(58 ops/s) 대비 48.8x |
| 64그룹 Multi-Paxos TCP + 그룹 간 WAL `fsync` (4샤드) | 3,285 ops/s | WAL 병합률 68.5x, P50 19.1ms, P99 22.3ms |

## 테스트 및 검증

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --no-deps
cargo tree -p openpaxos-engine -e normal
cargo test --workspace --all-features
cargo test -p openpaxos-testing --release --test sim -- --ignored --nocapture
```

## 라이선스

[MIT](LICENSE)
