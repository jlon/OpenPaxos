//! 日志条目与日志状态。

use crate::id::{Ballot, LogIndex};
// `NodeOf` 只在 serde 的 bound **字符串**里出现，编译器看不见引用，会报 unused。
#[allow(unused_imports)]
use crate::{ClusterConfig, CmdOf, NodeIdOf, NodeOf, PaxosTypeConfig};

/// 一条日志记录。
///
/// 由库定义（`DESIGN.md` D8）：使用者不实现 entry trait，也不参与 entry 的元信息。
///
/// 只派生 `Clone + Debug`：`Cmd` 的约束里没有 `Eq`，比较能力按需在 impl 上加 bound。
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(
    feature = "serde",
    serde(bound(
        serialize = "CmdOf<C>: serde::Serialize, NodeIdOf<C>: serde::Serialize, NodeOf<C>: serde::Serialize",
        deserialize = "CmdOf<C>: serde::Deserialize<'de>, NodeIdOf<C>: serde::Deserialize<'de>, NodeOf<C>: serde::Deserialize<'de>",
    ))
)]
#[derive(Clone, Debug)]
pub enum Entry<C: PaxosTypeConfig> {
    /// 业务命令。
    Normal(CmdOf<C>),
    /// 屏障写：没有业务语义，用于推进 `decided_idx` 或让位。
    Blank,
    /// 成员变更。
    Config(ClusterConfig<C>),
}

impl<C: PaxosTypeConfig> Entry<C> {
    /// 是否是配置条目。
    pub fn is_config(&self) -> bool {
        matches!(self, Self::Config(_))
    }
}

/// 带索引的条目。
///
/// **不带 per-entry ballot**：本库采用单一 `accepted_ballot`（`DESIGN.md` §4.3），
/// 整个 `(decided_idx, accepted_idx]` 后缀共用一个 ballot。
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(
    feature = "serde",
    serde(bound(
        serialize = "Entry<C>: serde::Serialize",
        deserialize = "Entry<C>: serde::Deserialize<'de>",
    ))
)]
#[derive(Clone, Debug)]
pub struct StoredEntry<C: PaxosTypeConfig> {
    /// 日志索引，从 1 开始。
    pub index: LogIndex,
    /// 记录内容。
    pub entry: Entry<C>,
}

/// 一次原子写。
///
/// 所有字段都是 `Option`，`None` 表示「不改动」。整批要么全部生效、要么全部不生效
/// （`DESIGN.md` D4）——Paxos 的新 leader 必须能「截断 + 追加 + 更新 ballot」一次做完，
/// 否则中途崩溃会留下无法解释的中间态。
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(
    feature = "serde",
    serde(bound(
        serialize = "StoredEntry<C>: serde::Serialize, NodeIdOf<C>: serde::Serialize",
        deserialize = "StoredEntry<C>: serde::Deserialize<'de>, NodeIdOf<C>: serde::Deserialize<'de>",
    ))
)]
#[derive(Clone, Debug, Default)]
pub struct LogBatch<C: PaxosTypeConfig> {
    /// 追加的记录，索引必须连续。
    pub entries: Vec<StoredEntry<C>>,
    /// 从该索引起截断（含）。合法范围是 `>= decided_idx + 1`。
    pub truncate_from: Option<LogIndex>,
    /// 压缩到该索引（含），此前的日志不再可读。
    pub purge_upto: Option<LogIndex>,
    /// 新的 `promised` ballot。
    pub promised: Option<Ballot<NodeIdOf<C>>>,
    /// 新的 `accepted_ballot`。
    pub accepted_ballot: Option<Ballot<NodeIdOf<C>>>,
    /// 新的 `decided_idx`。
    pub decided_idx: Option<LogIndex>,
}

impl<C: PaxosTypeConfig> LogBatch<C> {
    /// 是否不产生任何改动。
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
            && self.truncate_from.is_none()
            && self.purge_upto.is_none()
            && self.promised.is_none()
            && self.accepted_ballot.is_none()
            && self.decided_idx.is_none()
    }
}

/// 日志的持久化状态。
///
/// [`LogStore::state`](crate::LogStore::state) 与 [`LogStore::write`](crate::LogStore::write)
/// 都返回它：写入后直接拿到新状态，省一次往返。
#[derive(Clone, Debug)]
pub struct LogState<C: PaxosTypeConfig> {
    /// 承诺不再接受更低的 ballot。
    pub promised: Ballot<NodeIdOf<C>>,
    /// 当前后缀 `(decided_idx, accepted_idx]` 共用的接受 ballot。
    pub accepted_ballot: Ballot<NodeIdOf<C>>,
    /// 已接受的最高索引。
    pub accepted_idx: LogIndex,
    /// 已决定的最高索引。
    pub decided_idx: LogIndex,
    /// 压缩后的日志下界（此索引之前不可读）。
    pub first_index: LogIndex,
    /// 日志中最后一条记录的索引。
    pub last_index: LogIndex,
    /// 日志里最后一条 [`Entry::Config`]（含未 decide 的），附带其索引。
    ///
    /// 引擎重启后靠它重建 `effective_config`。`committed_config` 不能只靠它，
    /// 仍需按 `decided_idx` 过滤（`DESIGN.md` §16.2），所以索引必须一起给出。
    pub last_config: Option<(LogIndex, ClusterConfig<C>)>,
}

impl<C: PaxosTypeConfig> PartialEq for Entry<C>
where
    CmdOf<C>: PartialEq,
    crate::NodeOf<C>: PartialEq,
{
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Normal(a), Self::Normal(b)) => a == b,
            (Self::Config(a), Self::Config(b)) => a == b,
            (Self::Blank, Self::Blank) => true,
            _ => false,
        }
    }
}

impl<C: PaxosTypeConfig> Eq for Entry<C>
where
    CmdOf<C>: Eq,
    crate::NodeOf<C>: Eq,
{
}

impl<C: PaxosTypeConfig> PartialEq for StoredEntry<C>
where
    Entry<C>: PartialEq,
{
    fn eq(&self, other: &Self) -> bool {
        self.index == other.index && self.entry == other.entry
    }
}

impl<C: PaxosTypeConfig> Eq for StoredEntry<C> where Entry<C>: Eq {}
