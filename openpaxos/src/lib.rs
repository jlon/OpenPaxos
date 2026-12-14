//! OpenPaxos：一个 Paxos 共识工具箱。你带存储、状态机与网络，它管共识。
//!
//! # 三十秒上手
//!
//! ```no_run
//! use openpaxos::prelude::*;
//! use std::collections::BTreeMap;
//!
//! declare_paxos_types! {
//!     /// 你的类型配置：id 是 u64，节点地址是 String，命令是一个 KV 对。
//!     Kv { NodeId = u64, Node = String, Cmd = (String, u64) }
//! }
//!
//! # async fn run<L, S, N>(log: L, sm: S, net: N) -> Result<(), Box<dyn std::error::Error>>
//! # where
//! #     L: LogStore<Kv>,
//! #     S: StateMachine<Kv>,
//! #     S::SnapshotData: serde::Serialize + serde::de::DeserializeOwned,
//! #     N: Network<Kv>,
//! # {
//! let node = Paxos::start(1u64, Config::default(), log, sm, net).await?;
//!
//! // 空集群自举：写下索引 1 的配置，之后由第一次选举把它决定掉。
//! let members: BTreeMap<u64, String> = BTreeMap::from([(1u64, "node-1".to_owned())]);
//! node.initialize(members).await?;
//!
//! // 写，等它被应用。
//! let r = node.client_write(vec![("a".to_owned(), 1u64)], RespondWhen::Applied).await?;
//! # let _ = r;
//! # Ok(())
//! # }
//! ```
//!
//! # 你要实现三个 trait
//!
//! | trait | 你提供什么 | 契约在哪 |
//! |---|---|---|
//! | [`LogStore`] | 追加、截断、压缩日志，一个原子批接口 | `docs/API.md` §3 |
//! | [`StateMachine`] | `apply` 命令、构建与安装快照 | `docs/API.md` §4 |
//! | [`Network`] | 一条能发消息的 client 与一条能收消息的 listener | `docs/API.md` §5 |
//!
//! 三者都由 `openpaxos-testing` 的契约套件验证（`StorageSuite`、`NetworkSuite`，
//! 开启 `testing` feature 后见 `openpaxos::testing`）——**先跑套件，再接业务**。这条纪律的价值
//! 在实现期被反复证明：套件抓到的缺陷里，没有一个是「实现者会自己发现的」。
//!
//! # 你会踩到的三个语义差异
//!
//! 1. **`RespondWhen::Applied` 只保证 leader 自己应用完**，不保证 follower。要读到写，
//!    要么读 leader 的状态机，要么先 `read_index()`。
//! 2. **写超时意味着「可能已提交」**，不是失败。Paxos 允许一个写在没有回执的情况下
//!    被决定（leader 崩在发回执之前）。用业务幂等键消解，不要靠错误码判断。
//! 3. **非 leader 的写返回 [`ClientWriteError::ForwardToLeader`]**，只给 id 不给地址：
//!    怎么连属于你的拓扑知识，库不该猜。
//!
//! # 分层
//!
//! 使用者只看见 `Paxos` 与三个 trait。库内部四层，每层都可单独使用：
//!
//! - [`engine`]：纯逻辑状态机（`Event -> [Action]`），不碰 I/O，可同步测试
//! - `openpaxos_core`：事件循环与 I/O 泵
//! - `openpaxos-runtime`：门面实现（本 crate 重新导出它）
//! - `openpaxos::testing`（feature）：契约套件与确定性模拟器
//!
//! 这个 crate 只做重新导出与文档：**依赖 `openpaxos` 一个就够了**。

#![deny(missing_docs)]
#![deny(rustdoc::broken_intra_doc_links)]

/// 一个 `use` 就够了。
pub mod prelude {
    pub use openpaxos_runtime::{CoreMetrics, Paxos, View};
    // 通配而不是逐个列举：列举会漂移（第一版就漏了 15 个公开项，包括手写
    // `impl LogStore` 必需的 `LogReader`、以及 `BasicNode`/`Cmd`/`NodeId` 这些
    // 类型别名）。prelude 的定义就是「本 crate 的全部公开 API」，逐个抄一遍
    // 只是把 `openpaxos-types/src/lib.rs` 的 `pub use` 维护两次。
    pub use openpaxos_types::*;
}

pub use prelude::*;

/// 引擎层：`Event`/`Action`/`Engine`。
///
/// 只有在写确定性模拟或用同步测试驱动协议时才需要它；普通使用者用 [`Paxos`] 即可。
pub use openpaxos_engine as engine;

/// Multi-Paxos-Group 宿主（需开启 `multi` feature）：固定分片调度、跨组 WAL 单次 `fsync` 合并、
/// 节点级单连接多路复用传输与空闲组休眠（Hibernation）。
#[cfg(feature = "multi")]
pub use openpaxos_multi as multi;

/// 契约测试套件与确定性模拟器（需开启 `testing` feature）。
///
/// 默认不开：它们是 `[dev-dependencies]` 用的东西，强迫每个使用者的生产构建
/// 编译一遍测试工具没有意义。用法：
///
/// ```toml
/// [dev-dependencies]
/// openpaxos = { version = "0.1", features = ["testing"] }
/// ```
#[cfg(feature = "testing")]
pub use openpaxos_testing as testing;

/// tokio 版本，保证使用者与库用**同一个** tokio。
///
/// 依赖不同 minor 版本的 tokio 会让 `spawn` 与 channel 的类型不兼容，
/// 而这个错误在编译期的信息极难读懂。重新导出是 openraft 也采用的做法。
pub use openpaxos_core::tokio;
