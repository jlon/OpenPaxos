//! 契约测试套件与确定性模拟器。
//!
//! 两个彼此独立的工具：
//!
//! - [`storage`]：`StorageSuite`，对你实现的 [`LogStore`](openpaxos_types::LogStore) 与
//!   [`StateMachine`](openpaxos_types::StateMachine) 验契约（原子性、连续性、幂等、崩溃点）。
//! - [`sim`]：`Sim`，单线程、种子化、可控时钟的确定性模拟器，跑完整协议并检查不变式。
//! - [`network`]：`NetworkSuite`，对 `Network` 实现验保序与「失败可观测」，外加
//!   `MemNet`（按链路分队列的内存实现）、`OrderedTransport`/`ProtocolOrder`（验 runtime
//!   保序）、`DuplicatingTransport`（验引擎幂等）。
//!
//! 为什么不放进 `openpaxos-core`：契约套件是给**使用者**的实现写的测试，
//! 而 `core` 里放测试代码会让它多出 `dev-dependencies` 之外的公开 API 面。
//! 独立 crate 也让「违反契约」这件事有地方报（`StorageSuite` 的断言就是契约文本）。

#![warn(missing_docs)]

pub mod linearizability;
pub mod network;
pub mod sim;

pub mod storage;
