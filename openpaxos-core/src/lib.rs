//! `OpenPaxos` 的运行时：事件循环与 I/O 泵。
//!
//! 这里**没有共识判断**（`DESIGN.md` §5.4）。所有决策都在 [`openpaxos_engine`] 里，
//! 本 crate 只负责把引擎产出的 [`Action`](openpaxos_engine::Action) 变成真实的 I/O，并把 I/O 结果投回引擎。
//!
//! 三个不变量由本 crate 保证，且只有本 crate 能保证：
//!
//! 1. **引擎单写者**：`Engine` 被一个任务独占，不存在并发 `handle`。
//! 2. **日志写串行**：`Action::Log` 在同一个任务里 await 完再处理下一个事件，
//!    所以 `LogStore` 不需要内部锁（它的 `&mut self` 签名已经表达了这一点）。
//! 3. **每个 peer 保序**：每个目标节点一个 `mpsc`，由 `Action` 的顺序决定入队顺序
//!    （`DESIGN.md` §5.5 契约 T1）。

#![deny(missing_docs)]

mod core;
mod io;
mod worker;

pub use core::{Command, Core, CoreHandle, CoreMetrics, View};
pub use io::{AppliedGap, SnapshotDecodeError};

/// 运行时重导出：使用方不必直接依赖 `tokio`。
pub use tokio;
