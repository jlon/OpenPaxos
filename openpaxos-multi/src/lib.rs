//! `openpaxos-multi`：工业级 Multi-Paxos-Group（对标 `TiKV` `BatchSystem` / Dragonboat `NodeHost`）。
//!
//! # 核心架构
//!
//! 1. **固定分片调度（Sharded Pollers）**：单节点用固定数量 `num_shards` 个异步 worker 驱动任意数量
//!    的纯 [`openpaxos_engine::Engine`] 实例，彻底消除每组 `tokio::spawn` 任务与定时器风暴。
//! 2. **跨组 WAL 合并落盘（Cross-Group Group Commit）**：同一分片周期内多组产生的 `Action::Log`
//!    自动聚合为单次 [`MultiLogStore::write_multi`]，多个共识组共享同一次 `fsync`。
//! 3. **节点级多路复用传输（Multiplexed Transport）**：节点对节点维护唯一有序连接，批量合帧发送
//!    `(GroupId, Message)`。
//! 4. **空闲组休眠（Group Hibernation）**：无未决请求且副本水位已追平的组自动挂起心跳与选举定时器，
//!    闲置分片零网络流量、零 CPU 唤醒；任意写入或入站消息毫秒级瞬时唤醒。
//!
//! # 模块划分（高内聚、低耦合）
//!
//! - [`traits`]：存储、状态机、多路复用网络抽象契约（零运行时耦合）；
//! - [`config`]：宿主配置与校验；
//! - [`metrics`]：无锁原子运行指标与每组只读视图；
//! - [`host`]：类型擦除、可廉价克隆的 [`MultiPaxos`] 门面；
//! - [`wal`]：分段跨组共享 WAL（稀疏偏移索引 + 无锁并发 `pread` + O(1) 跨组段回收）；
//! - [`adapters`]：内存与真实异步多路复用 `TcpMultiNet` 参照实现。

#![deny(missing_docs)]

pub mod adapters;
pub mod config;
pub mod host;
pub mod metrics;
mod router;
mod shard;
pub mod traits;
pub mod wal;

pub use config::MultiConfig;
pub use host::{MultiError, MultiPaxos};
pub use metrics::{GroupView, HostMetrics, HostMetricsSnapshot};
pub use traits::{
    GroupId, MultiLogReader, MultiLogStore, MultiNetwork, MultiNetworkClient, MultiNetworkListener,
    MultiStateMachine,
};
pub use wal::{WalMultiLog, WalMultiOptions, WalMultiReader};
