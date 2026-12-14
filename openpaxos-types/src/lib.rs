//! `OpenPaxos` 的公共类型、trait 与仲裁集合。
//!
//! 本 crate 不含任何 I/O 与运行时，只有数据类型和签名。设计见 `docs/DESIGN.md`。
#![deny(missing_docs)]

pub mod auth;
pub mod primitives;
pub mod quorum;
pub mod traits;
pub mod wire;

mod entry;
mod id;
mod membership;
mod message;
mod result;
mod runtime;
mod type_config;

pub use entry::{Entry, LogBatch, LogState, StoredEntry};
pub use id::{Ballot, BallotOf, LogIndex};
pub use membership::ClusterConfig;
pub use message::{Message, NotAcceptedReason, Snapshot, SnapshotMeta};
pub use result::{ClientWriteError, InitializeError, ReadState, RespondWhen, WriteResult};

/// 「一堆节点」的集合类型（grants 等）。
pub type IdSet<C> = std::collections::BTreeSet<<C as PaxosTypeConfig>::NodeId>;
pub use primitives::{Fatal, RespondError, Responder, Unsent};
pub use runtime::{Backoff, Config, SnapshotPolicy};
pub use traits::{
    AppliedState, Clock, IoError, IoPurpose, LogIoId, LogReader, LogStore, Network, NetworkClient,
    NetworkListener, StateMachine,
};

pub use quorum::{BothQuorums, Explicit, Majority, QuorumError, QuorumRule, QuorumSet};
pub use type_config::{
    BasicNode, Cmd, CmdOf, CmdResult, CmdResultOf, Empty, ErrorSource, Instant, InstantOf, Node,
    NodeId, NodeIdOf, NodeOf, PaxosTypeConfig, SnapshotData,
};
