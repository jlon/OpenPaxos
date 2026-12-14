//! `OpenPaxos` 的确定性引擎。
//!
//! 引擎是 `fn handle(&mut self, ev: Event) -> Actions` 的纯状态机：无 `async`、无 `await`、
//! 无锁（`DESIGN.md` §5.1）。整个 crate 只依赖 `openpaxos-types`，因此「引擎不碰 I/O」
//! 由 Cargo 的依赖图强制，而不是靠 code review（`DESIGN.md` D2）。

#![deny(missing_docs)]

mod action;
mod engine;
mod event;
mod handler;
mod state;

pub use action::{
    Action, Actions, LogOp, NetOp, PurgeOp, ReadPurpose, RespondOp, SmOp, TimerKind, TimerOp,
};
pub use engine::Engine;
pub use event::{Event, ProposeRequest};
pub use state::{
    Leader, LeaderPhase, Mode, NodeState, Pending, PendingFollowerRead, PendingMembership,
    PendingRead, PendingSnapshot, PendingWrite, Progress, ProgressState, PromiseInfo,
};
