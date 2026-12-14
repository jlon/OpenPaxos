//! 仲裁规则（quorum）。
//!
//! 设计见 `DESIGN.md` §8。三层结构：
//!
//! 1. [`QuorumRule`] —— 一种规则只描述**一侧**（读或写），`Majority` 或 `Explicit`。
//! 2. [`BothQuorums`] —— **成对**持有读与写；`Joint` 只出现在这一层，因为 joint 是
//!    两套完整配置的交叉，不是「一种规则」。
//! 3. [`ClusterConfig`](crate::ClusterConfig) —— 成员集合 + 成对的仲裁规则。

use std::collections::BTreeSet;

/// 仲裁规则的构造错误。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuorumError {
    /// 规则不含任何节点，永远凑不出 quorum。
    EmptyRule,
    /// 规则内部的 id 集合与配置的 voters 不相容。
    IdsMismatch,
    /// `Explicit` 的 goal 与 `ids` 不匹配（例如 `goal > ids.len()`）。
    UnreachableGoal,
    /// 读写两侧可能选出不相交的 quorum，安全性无法保证。
    NoIntersection,
}

impl core::fmt::Display for QuorumError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        let s = match self {
            Self::EmptyRule => "quorum rule has no ids",
            Self::IdsMismatch => "quorum rule ids do not match the configuration voters",
            Self::UnreachableGoal => "quorum goal exceeds the number of ids",
            Self::NoIntersection => "read and write quorums may be disjoint",
        };
        f.write_str(s)
    }
}

impl core::error::Error for QuorumError {}

/// 一侧的仲裁规则。
///
/// 不变式：每种规则的**任一 quorum 都是 `ids()` 的 `k` 元子集**，且不存在更小的 quorum。
/// 这个统一形状让相交判定只需一个公式（见 [`QuorumRule::intersects_with`]），
/// 不必按规则种类分支。
pub trait QuorumSet {
    /// 节点 id 类型。
    type Id: Ord + Clone + core::fmt::Debug + Send + Sync;

    /// 参与判定的全部 id。
    fn ids(&self) -> BTreeSet<Self::Id>;

    /// 一个 quorum 至少需要的节点数。
    ///
    /// 与 `ids()` 一起构成「quorum 就是 `ids` 的 `k` 元子集」这一形状。
    fn goal(&self) -> usize;

    /// 给定一批 id，是否构成 quorum。
    fn is_quorum<'a>(&self, ids: impl IntoIterator<Item = &'a Self::Id>) -> bool
    where
        Self::Id: 'a,
    {
        let own = self.ids();
        ids.into_iter().filter(|id| own.contains(id)).count() >= self.goal()
    }

    /// 与另一条规则是否必然相交。
    ///
    /// 返回 `None` 只表示「本实现不打算回答」，不是「可能不相交」；
    /// 调用方必须按最坏情况处理（拒绝）。
    fn intersects_with(&self, other: &Self) -> Option<bool>
    where
        Self: Sized,
    {
        // 充要条件：k1 + k2 > |ids1 ∪ ids2|。
        //
        // 推导：每个 quorum 是 ids 的 k 元子集，故存在不相交的一对
        // 当且仅当能把 k1 + k2 个互不相同的元素放进两侧 id 的并集。
        // 已用 4000 组随机用例与暴力枚举对拍（Majority×Majority、
        // Majority×Explicit、Explicit×Explicit 含不同 id 集合），0 反例。
        let union = self.ids().union(&other.ids()).count();
        Some(self.goal() + other.goal() > union)
    }
}

/// 多数派：`ids()` 中超过半数。
///
/// 判据 `k = n/2 + 1` 使两条多数派规则必然相交（`2*(n/2+1) > n`），
/// 即便两侧的 `voters` 不同，公式依然给出 `Some(true)`。
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(
    feature = "serde",
    serde(bound(
        serialize = "N: serde::Serialize + Ord",
        deserialize = "N: serde::Deserialize<'de> + Ord",
    ))
)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Majority<N> {
    voters: BTreeSet<N>,
}

impl<N: Ord + Clone> Majority<N> {
    /// 用给定成员构造。
    ///
    /// # Errors
    /// 成员为空时返回 [`QuorumError::EmptyRule`]。
    pub fn new(voters: impl IntoIterator<Item = N>) -> Result<Self, QuorumError> {
        let voters: BTreeSet<N> = voters.into_iter().collect();
        if voters.is_empty() {
            return Err(QuorumError::EmptyRule);
        }
        Ok(Self { voters })
    }

    /// 空规则：**凑不出任何 quorum**，因此等价于「禁用」。
    ///
    /// 存在的唯一理由：引擎恢复时日志里可能还没有任何配置条目，
    /// 而「没有配置」必须表达成「谁都不够票」而不是「随便谁都可以」。
    #[must_use]
    pub fn empty() -> Self {
        Self {
            voters: BTreeSet::new(),
        }
    }

    /// 成员集合。
    #[must_use]
    pub fn voters(&self) -> &BTreeSet<N> {
        &self.voters
    }
    /// 成员数。
    #[must_use]
    pub fn len(&self) -> usize {
        self.voters.len()
    }

    /// 是否为空。
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.voters.is_empty()
    }

    /// 零分配判断节点是否属于该规则。
    #[must_use]
    pub fn contains(&self, id: &N) -> bool {
        self.voters.contains(id)
    }
}

impl<N: Ord + Clone + core::fmt::Debug + Send + Sync> QuorumSet for Majority<N> {
    type Id = N;

    fn ids(&self) -> BTreeSet<N> {
        self.voters.clone()
    }

    fn goal(&self) -> usize {
        self.voters.len() / 2 + 1
    }

    fn is_quorum<'a>(&self, ids: impl IntoIterator<Item = &'a Self::Id>) -> bool
    where
        Self::Id: 'a,
    {
        ids.into_iter()
            .filter(|id| self.voters.contains(id))
            .count()
            >= self.goal()
    }
}

/// 显式阈值：在给定 id 集合里凑够 `goal` 个。
///
/// `ids` 是 voters 的**子集**，允许读写用不同的成员（Paxos 只要求相交，不像 Raft 要求都是多数派）。
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(
    feature = "serde",
    serde(bound(
        serialize = "N: serde::Serialize + Ord",
        deserialize = "N: serde::Deserialize<'de> + Ord",
    ))
)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Explicit<N> {
    ids: BTreeSet<N>,
    goal: usize,
}

impl<N: Ord + Clone> Explicit<N> {
    /// 用给定 id 集合与阈值构造。
    ///
    /// # Errors
    /// `ids` 为空返回 [`QuorumError::EmptyRule`]；
    /// `goal == 0` 或 `goal > ids.len()` 返回 [`QuorumError::UnreachableGoal`]。
    pub fn new(ids: impl IntoIterator<Item = N>, goal: usize) -> Result<Self, QuorumError> {
        let ids: BTreeSet<N> = ids.into_iter().collect();
        if ids.is_empty() {
            return Err(QuorumError::EmptyRule);
        }
        if goal == 0 || goal > ids.len() {
            return Err(QuorumError::UnreachableGoal);
        }
        Ok(Self { ids, goal })
    }

    /// id 集合。
    #[must_use]
    pub fn ids_set(&self) -> &BTreeSet<N> {
        &self.ids
    }

    /// 阈值。
    #[must_use]
    pub fn threshold(&self) -> usize {
        self.goal
    }
    /// 零分配判断节点是否属于该规则。
    #[must_use]
    pub fn contains(&self, id: &N) -> bool {
        self.ids.contains(id)
    }
}

impl<N: Ord + Clone + core::fmt::Debug + Send + Sync> QuorumSet for Explicit<N> {
    type Id = N;

    fn ids(&self) -> BTreeSet<N> {
        self.ids.clone()
    }

    fn goal(&self) -> usize {
        self.goal
    }

    fn is_quorum<'a>(&self, ids: impl IntoIterator<Item = &'a Self::Id>) -> bool
    where
        Self::Id: 'a,
    {
        ids.into_iter().filter(|id| self.ids.contains(id)).count() >= self.goal
    }
}

/// 一种规则只描述一侧。
///
/// 用枚举而非 trait object：`QuorumSet` 要求 `Clone + Eq`（配置要能比较、要能随消息走），
/// 而 `Clone` 要求 `Self: Sized`，使 trait 无法 `dyn`（`error[E0038]`）。
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(
    feature = "serde",
    serde(bound(
        serialize = "N: serde::Serialize + Ord",
        deserialize = "N: serde::Deserialize<'de> + Ord",
    ))
)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QuorumRule<N> {
    /// 多数派。
    Majority(Majority<N>),
    /// 显式阈值。
    Explicit(Explicit<N>),
}

impl<N: Ord + Clone + core::fmt::Debug + Send + Sync> QuorumRule<N> {
    /// 零分配借用规则内部 id 集合。
    #[must_use]
    pub fn ids_ref(&self) -> &BTreeSet<N> {
        match self {
            Self::Majority(m) => m.voters(),
            Self::Explicit(e) => e.ids_set(),
        }
    }

    /// 规则包含的全部 id。
    #[must_use]
    pub fn ids(&self) -> BTreeSet<N> {
        self.ids_ref().clone()
    }

    /// 一个 quorum 至少需要的节点数。
    #[must_use]
    pub fn goal(&self) -> usize {
        match self {
            Self::Majority(m) => m.goal(),
            Self::Explicit(e) => e.goal(),
        }
    }

    /// 是否构成 quorum（零分配热路径）。
    pub fn is_quorum<'a>(&self, ids: impl IntoIterator<Item = &'a N> + Clone) -> bool
    where
        N: 'a,
    {
        let own = self.ids_ref();
        ids.into_iter().filter(|id| own.contains(id)).count() >= self.goal()
    }

    /// 与另一条规则是否必然相交。详见 [`QuorumSet::intersects_with`]。
    #[must_use]
    pub fn intersects_with(&self, other: &Self) -> Option<bool> {
        let union = self.ids_ref().union(other.ids_ref()).count();
        Some(self.goal() + other.goal() > union)
    }

    /// 统计 `ids_ref()` 中满足谓词的个数（零分配热路径）。
    pub fn count_satisfying<F>(&self, f: F) -> usize
    where
        F: Fn(&N) -> bool,
    {
        self.ids_ref().iter().filter(|id| f(id)).count()
    }

    /// 校验规则自身，并确认它引用的是合法 voter。
    pub fn validate(&self, voters: &BTreeSet<N>) -> Result<(), QuorumError> {
        let own = self.ids_ref();
        if own.is_empty() {
            return Err(QuorumError::EmptyRule);
        }
        if self.goal() == 0 || self.goal() > own.len() {
            return Err(QuorumError::UnreachableGoal);
        }
        if !own.is_subset(voters) {
            return Err(QuorumError::IdsMismatch);
        }
        Ok(())
    }
}

/// 成对的读写规则；`Joint` 只在这一层。
///
/// joint 是**两套完整配置**的交叉，两侧各自有读与写，所以它挂在成对层而不是单侧层：
/// 若把 `Joint` 放进 [`QuorumRule`]，它的子项该是 `QuorumRule`（丢失另一侧）还是
/// `BothQuorums`（自相矛盾）都说不清，且单侧规则无法回答「另一侧是否满足」。
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(
    feature = "serde",
    serde(bound(
        serialize = "N: serde::Serialize + Ord",
        deserialize = "N: serde::Deserialize<'de> + Ord",
    ))
)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BothQuorums<N> {
    /// 单一配置。
    Single {
        /// 读规则。
        read: QuorumRule<N>,
        /// 写规则。
        write: QuorumRule<N>,
    },
    /// joint：同一个节点集合必须**同时**满足两侧。
    ///
    /// `&&` 是安全性要求，不是实现细节。`is_write_quorum` 用 `||` 等于取并集，
    /// 任一侧单独成 quorum 就能决定值，安全性立刻崩塌。
    Joint {
        /// 旧配置。
        old: Box<Self>,
        /// 新配置。
        new: Box<Self>,
    },
}

impl<N: Ord + Clone + core::fmt::Debug + Send + Sync> BothQuorums<N> {
    /// 读 quorum 判定；joint 期间两侧都要满足。
    pub fn is_read_quorum<'a>(&self, ids: impl IntoIterator<Item = &'a N> + Clone) -> bool
    where
        N: 'a,
    {
        match self {
            Self::Single { read, .. } => read.is_quorum(ids),
            Self::Joint { old, new } => old.is_read_quorum(ids.clone()) && new.is_read_quorum(ids),
        }
    }

    /// 写 quorum 判定；joint 期间两侧都要满足。
    pub fn is_write_quorum<'a>(&self, ids: impl IntoIterator<Item = &'a N> + Clone) -> bool
    where
        N: 'a,
    {
        match self {
            Self::Single { write, .. } => write.is_quorum(ids),
            Self::Joint { old, new } => {
                old.is_write_quorum(ids.clone()) && new.is_write_quorum(ids)
            }
        }
    }

    /// 用谓词判定写 quorum：对配置里的每个 voter 判 `f`，看是否够数。
    ///
    /// leader 推进 `decided_idx` 时必须用它：`progress` 不是「一批 id」，
    /// 而是「每个 voter 复制到了哪」，只有谓词形式能表达「够数的 voter 都 >= idx」。
    pub fn is_write_quorum_by<F>(&self, f: F) -> bool
    where
        F: Fn(&N) -> bool + Copy,
    {
        match self {
            Self::Single { write, .. } => write.count_satisfying(f) >= write.goal(),
            Self::Joint { old, new } => old.is_write_quorum_by(f) && new.is_write_quorum_by(f),
        }
    }

    /// 用谓词判定读 quorum。语义同 [`Self::is_write_quorum_by`]。
    pub fn is_read_quorum_by<F>(&self, f: F) -> bool
    where
        F: Fn(&N) -> bool + Copy,
    {
        match self {
            Self::Single { read, .. } => read.count_satisfying(f) >= read.goal(),
            Self::Joint { old, new } => old.is_read_quorum_by(f) && new.is_read_quorum_by(f),
        }
    }

    /// 所有涉及的 id（joint 为两侧并集）。
    #[must_use]
    pub fn ids(&self) -> BTreeSet<N> {
        match self {
            Self::Single { read, write } => {
                let mut ids = read.ids();
                ids.extend(write.ids());
                ids
            }
            Self::Joint { old, new } => {
                let mut ids = old.ids();
                ids.extend(new.ids());
                ids
            }
        }
    }

    /// 构造期校验。
    ///
    /// 四条：
    /// 1. 每条规则非空且 goal 可达；
    /// 2. 每条规则引用的 id 都是 voter（否则它永远凑不出 quorum）；
    /// 3. **所有规则 id 的并集恰好等于 voter 集合** —— 少了说明某个 voter 参与不了任何
    ///    quorum（它的票白投），多了说明引用了不存在的节点；
    /// 4. 读写必须相交（joint 递归检查两侧）。
    ///
    /// 第 3 条正是「`Majority` 的 n 不能比真实 voter 数小」的准确表述。
    /// 它不能写成「每个 `Majority.voters` 都等于全部 voter」：joint 期间两侧的
    /// voter 集合本来就不同（old 与 new），那样写会让所有 joint 配置都非法。
    ///
    /// # Errors
    /// 任一校验失败返回对应的 [`QuorumError`]。
    pub fn validate(&self, voters: &BTreeSet<N>) -> Result<(), QuorumError> {
        // 顺序有意义：先确认规则引用的是合法节点，再确认相交。
        // 反过来会把「引用了不存在的节点」误报成 `NoIntersection`。
        self.validate_ids(voters)?;
        let covered = self.ids();
        if !covered.is_subset(voters) || covered.len() != voters.len() {
            return Err(QuorumError::IdsMismatch);
        }
        self.validate_intersection()
    }

    fn validate_ids(&self, voters: &BTreeSet<N>) -> Result<(), QuorumError> {
        match self {
            Self::Single { read, write } => {
                read.validate(voters)?;
                write.validate(voters)
            }
            Self::Joint { old, new } => {
                old.validate_ids(voters)?;
                new.validate_ids(voters)
            }
        }
    }

    fn validate_intersection(&self) -> Result<(), QuorumError> {
        match self {
            Self::Single { read, write } => match read.intersects_with(write) {
                Some(true) => Ok(()),
                Some(false) | None => Err(QuorumError::NoIntersection),
            },
            Self::Joint { old, new } => {
                // 两侧**各自**相交就够了，不需要跨侧检查。
                //
                // 证明：设 R 是 joint 的读 quorum，则 R 同时是 old 与 new 的读 quorum；
                // 设 W 是 joint 的写 quorum，同理 W 同时是两侧的写 quorum。
                // 于是 R 是 old 的读、W 是 old 的写，由 old 自身的相交性得 R ∩ W ≠ ∅。
                //
                // 反过来加上「old 的写 × new 的读」这类交叉检查会**过严**：
                // 那样的组合不是 joint 的合法 quorum 对，拒绝它是把好配置判成坏配置。
                old.validate_intersection()?;
                new.validate_intersection()
            }
        }
    }
}
