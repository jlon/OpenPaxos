# OpenPaxos

[English](README.md) | [简体中文](README.zh-CN.md) | **日本語** | [한국어](README.ko.md) | [Español](README.es.md) | [Deutsch](README.de.md) | [Français](README.fr.md)

Rust で実装された Multi-Paxos 合意形成ツールキットです。ストレージ・ステートマシン・ネットワークを差し込めば、合意形成をライブラリ側が担います。

- `#![forbid(unsafe_code)]`、Rust 1.85+
- I/O を持たない純粋なプロトコルエンジン（`openpaxos-engine` は `openpaxos-types` のみに依存）と決定論的シミュレータ
- 単一グループ `Paxos<C>` およびシャーディング対応 `MultiPaxos<G, C>`（グループ横断 WAL の単一 `fsync` 統合・アイドルグループの休止）
- Flexible Paxos の非対称クォーラム（`R + W > N`）、0-RTT Leader Lease Read、Follower 線形化可能リード、Joint Consensus、Pre-Vote、Leader Transfer をサポート
- ライセンス: MIT

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/architecture-dark.svg">
  <img alt="OpenPaxos Architecture" src="docs/assets/architecture-light.svg" width="100%">
</picture>

## インストール

```toml
[dependencies]
openpaxos = "0.1"
# Multi-Paxos-Group ホストを使う場合:
# openpaxos = { version = "0.1", features = ["multi"] }

[dev-dependencies]
# StorageSuite / NetworkSuite / 線形化可能性検証器を使う場合:
openpaxos = { version = "0.1", features = ["testing"] }
```

## クイックスタート

### 単一グループの読み書き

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

    // Paxos<Kv> は型消去されており軽量に Clone 可能
    let node = Paxos::start(1u64, cfg, log, sm, net).await?;

    // 空クラスタをインデックス 1 で初期化
    let members = BTreeMap::from([
        (1u64, "127.0.0.1:7001".to_owned()),
        (2u64, "127.0.0.1:7002".to_owned()),
        (3u64, "127.0.0.1:7003".to_owned()),
    ]);
    node.initialize(members).await?;

    // 書き込み（並列リクエストは自動で Group Commit される）
    let r = node
        .client_write_one(("a".to_owned(), 1), RespondWhen::Applied)
        .await?;
    println!("committed at index {}", r.first_index);

    // 線形化可能リード: ローカル状態機械が read.index に追いついてから参照する
    let read = node.read_index().await?;
    println!("read index = {}", read.index);

    // Prometheus テキスト形式のメトリクス出力
    let _prom = node.metrics().to_prometheus(node.id());

    node.shutdown().await;
    Ok(())
}
```

### 非対称クォーラム（Flexible Paxos）

Multi-Paxos では読み取りクォーラムと書き込みクォーラムが交差していれば十分です（`R + W > N`）。5 ノード構成で「書き込み 2・読み取り 4」にする例：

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

固定数のシャードで多数の合意グループを単一プロセスに収容し、グループ横断 WAL のバッチ書き込みとアイドル休止を行います：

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

    // 永続化・実 TCP には WalMultiLog::open / TcpMultiNet::bind_authenticated を使用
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

### サンプルと運用 CLI の実行

```bash
cargo run -p kv-mem
cargo run -p kv-tcp
cargo run --release -p openpaxos-bench
cargo run -p openpaxos-walstore --bin wal_admin -- inspect /path/to/wal
cargo run -p openpaxos-walstore --bin wal_admin -- force-single /path/to/wal 1 127.0.0.1:7001
```

## 実装すべき 3 つのトレイト

| トレイト | 役割 | 仕様 |
|---|---|---|
| `LogStore` / `LogReader` | 単一バッチのアトミック書き込み（追記・切り詰め・パージ）と範囲読み取り | [docs/API.md](docs/API.md) §3 |
| `StateMachine` | `apply`、非同期スナップショット構築（`+ 'static`）、インストール | [docs/API.md](docs/API.md) §4 |
| `Network` / `NetworkClient` / `NetworkListener` | ピアへの送信と `(from, Message)` の受信 | [docs/API.md](docs/API.md) §5 |

独自実装を業務コードへ繋ぐ前に、`openpaxos::testing` の `StorageSuite` と `NetworkSuite` を必ず通してください。

注意点：

1. `build_snapshot` は `apply` と並列実行するため `+ 'static` を要求します。`async fn` で書くと借用エラーになるため、所有権を先に取り出して `async move { ... }` を返します。
2. `RespondWhen::Applied` はリーダー側の適用完了のみを保証します。他ノードからの Read-after-Write にはリーダー読み取りか `read_index()` を使用します。
3. `ClientWriteError::Timeout` は「コミット済みの可能性あり」を意味します。冪等キーで重複排除してください。非リーダーへの書き込みは `ForwardToLeader(Option<NodeId>)` を返します。

## クレート構成

| クレート | 役割 | I/O |
|---|---|---|
| `openpaxos` | ファサード（`Paxos` / `prelude` / `declare_paxos_types!` / `multi` / `testing` を再エクスポート） | なし |
| `openpaxos-types` | 公開型・トレイト、`Ballot`、`ClusterConfig`、`QuorumRule`、`wire::WireEnvelope`、`auth`（SHA-256 / HMAC-SHA256） | なし |
| `openpaxos-engine` | 純粋ステートマシン `Engine::handle(Event) -> Actions` | なし |
| `openpaxos-core` | 非同期ランタイム（`LogWorker` / `SmWorker` / 2 レーン優先制御 `PeerWorker` / `LogCache` / `tracing` / Prometheus） | あり |
| `openpaxos-runtime` | 型消去された `Paxos<C>` 実装 | あり |
| `openpaxos-multi` | マルチグループホスト（シャードスケジューラ、セグメント分割 `WalMultiLog`、多重化 `TcpMultiNet`、休止機能） | あり |
| `openpaxos-testing` | 契約テストスイート、決定論的シミュレータ、Herlihy-Wing 線形化可能性検証器 | あり |
| `openpaxos-memstore` | インメモリ参照実装 | ディスクなし |
| `openpaxos-walstore` | セグメント分割 `WalLog`（24B インデックス、`pread`、O(1) セグメント回収）、チャンク化 `SnapshotStore`、`wal_admin` CLI | あり |
| `kv-mem` / `kv-tcp` / `openpaxos-bench` | サンプル、マルチプロセス `SIGKILL` カオステスト、ベンチマーク | あり |

## Raft との主な違い

| | Raft | Multi-Paxos (OpenPaxos) |
|---|---|---|
| クォーラム | 読み書きとも過半数 | 読み書きが交差する任意構成（`R + W > N`） |
| リーダー選出 | 最新コミットログ保持者に限定 | 任意の voter が立候補し `Promise` から権威サフィックスを採用 |
| ログ末尾 | エントリごとに term を保持 | 単一 `accepted_ballot`、新リーダーが `AcceptSync` で整合 |
| 構成変更 | Joint Consensus | Joint Consensus |

## ベンチマーク

Apple Silicon macOS（ローカル APFS 実 `fsync`）、`cargo run --release -p openpaxos-bench`：

| シナリオ | スループット | レイテンシ / 備考 |
|---|---|---|
| 純粋エンジン 3 ノード完全コミット（50,000 回） | 1,159,330 commits/s | 863 ns/commit（216 ns/event） |
| 3 ノード Mem Group Commit（64 並列） | 647,680 ops/s | 逐次比 18.1x、P50 92.8µs |
| 3 ノード Mem ReadProbe リード（64 並列） | 731,756 QPS | P50 82.2µs |
| 3 ノード Mem 0-RTT Lease Read（64 並列） | 2,288,200 QPS | P50 26.6µs、P99 58.5µs |
| 3 ノード TCP + セグメント WAL `fsync`（64 並列） | 2,822 ops/s | 単一クライアント（58 ops/s）比 48.8x |
| 64 グループ Multi-Paxos TCP + 横断 WAL `fsync`（4 シャード） | 3,285 ops/s | WAL 統合率 68.5x、P50 19.1ms、P99 22.3ms |

## 検証コマンド

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --no-deps
cargo tree -p openpaxos-engine -e normal
cargo test --workspace --all-features
cargo test -p openpaxos-testing --release --test sim -- --ignored --nocapture
```

## ライセンス

[MIT](LICENSE)
