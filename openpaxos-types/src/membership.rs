//! 集群成员配置。

use crate::quorum::BothQuorums;
// `NodeOf` 只在 serde 的 bound **字符串**里出现，编译器看不见引用，会报 unused。
#[allow(unused_imports)]
use crate::{NodeIdOf, NodeOf, PaxosTypeConfig};
use std::collections::BTreeMap;

/// 一套完整的成员配置。
///
/// `learners` **不属于任何 quorum**：`Majority`/`Explicit` 的判定只看 `voters`。
/// 这与 Raft 的「learner 不算投票成员」一致。
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(
    feature = "serde",
    serde(bound(
        serialize = "NodeIdOf<C>: serde::Serialize, NodeOf<C>: serde::Serialize",
        deserialize = "NodeIdOf<C>: serde::Deserialize<'de>, NodeOf<C>: serde::Deserialize<'de>",
    ))
)]
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ClusterConfig<C: PaxosTypeConfig> {
    /// 配置代次：初始化时为 0，每完成一次成员变更 `+1`。
    ///
    /// 只用于**过期包过滤**（`incoming.config_id >= 本地` 才接受），不参与
    /// [`Ballot`](crate::Ballot) 的排序。joint 配置的 old 与 new 共用同一个代次——
    /// 否则跨两侧的消息会被当成过期丢弃，joint 永远推进不下去。
    ///
    /// 它必须是配置的字段而不是引擎的独立计数器：收到一个 ballot 时，节点要判断
    /// 「这个 ballot 属于比我更旧的配置代次吗」，而这只能拿本地的配置来比。
    pub config_id: u64,
    /// 投票成员及其元信息。
    pub voters: BTreeMap<NodeIdOf<C>, crate::NodeOf<C>>,
    /// 非投票成员（只接收日志，不参与多数派）。
    pub learners: BTreeMap<NodeIdOf<C>, crate::NodeOf<C>>,
    /// 读/写仲裁规则。
    pub quorum: BothQuorums<NodeIdOf<C>>,
}

impl<C: PaxosTypeConfig> ClusterConfig<C> {
    /// 构造并校验。代次为 0（集群初始化）。
    ///
    /// # Errors
    /// 见 [`BothQuorums::validate`]；此外 learner 与 voter 重叠也会被拒。
    pub fn new(
        voters: impl IntoIterator<Item = (NodeIdOf<C>, crate::NodeOf<C>)>,
        quorum: BothQuorums<NodeIdOf<C>>,
    ) -> Result<Self, crate::QuorumError> {
        Self::with_learners(voters, std::iter::empty(), quorum)
    }

    /// 构造并校验，带 learner。
    ///
    /// # Errors
    /// 见 [`BothQuorums::validate`]；此外 learner 与 voter 重叠也会被拒。
    pub fn with_learners(
        voters: impl IntoIterator<Item = (NodeIdOf<C>, crate::NodeOf<C>)>,
        learners: impl IntoIterator<Item = (NodeIdOf<C>, crate::NodeOf<C>)>,
        quorum: BothQuorums<NodeIdOf<C>>,
    ) -> Result<Self, crate::QuorumError> {
        let voters: BTreeMap<_, _> = voters.into_iter().collect();
        let learners: BTreeMap<_, _> = learners.into_iter().collect();
        if voters.is_empty() {
            return Err(crate::QuorumError::EmptyRule);
        }
        if voters.keys().any(|id| learners.contains_key(id)) {
            return Err(crate::QuorumError::IdsMismatch);
        }
        quorum.validate(&voters.keys().copied().collect())?;
        Ok(Self {
            config_id: 0,
            voters,
            learners,
            quorum,
        })
    }

    /// 配置代次。
    #[must_use]
    pub fn config_id(&self) -> u64 {
        self.config_id
    }

    /// 本配置的下一个代次：用于生成成员变更的目标配置。
    ///
    /// 只递增代次、不动成员，便于「先算代次，再决定成员」的两步写法。
    #[must_use]
    pub fn next_generation(&self) -> u64 {
        self.config_id + 1
    }

    /// 是否投票成员。
    pub fn is_voter(&self, id: &NodeIdOf<C>) -> bool {
        self.voters.contains_key(id)
    }

    /// 是否 learner。
    pub fn is_learner(&self, id: &NodeIdOf<C>) -> bool {
        self.learners.contains_key(id)
    }

    /// 该节点的元信息（voter 或 learner）。
    pub fn node(&self, id: &NodeIdOf<C>) -> Option<&crate::NodeOf<C>> {
        self.voters.get(id).or_else(|| self.learners.get(id))
    }

    /// 全部节点（voter + learner）。
    #[must_use]
    pub fn all_ids(&self) -> std::collections::BTreeSet<NodeIdOf<C>> {
        self.voters
            .keys()
            .chain(self.learners.keys())
            .copied()
            .collect()
    }

    /// 投票成员集合。
    #[must_use]
    pub fn voter_ids(&self) -> std::collections::BTreeSet<NodeIdOf<C>> {
        self.voters.keys().copied().collect()
    }
}
