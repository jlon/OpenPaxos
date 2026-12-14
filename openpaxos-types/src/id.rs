//! 标识类型：日志索引、选举轮次。

use core::cmp::Ordering;
use core::fmt;

/// `C` 对应的 ballot 类型。
pub type BallotOf<C> = Ballot<<C as crate::PaxosTypeConfig>::NodeId>;

/// 日志索引。`0` 表示空日志，第一条记录是 `1`。
pub type LogIndex = u64;

/// 选举轮次。
///
/// 字段语义与顺序规则见 `DESIGN.md` §4.1：
///
/// - **排序只看 `(round, priority, node_id)`**，`config_id` 不参与。
/// - 因此 `Eq` 也必须只看这三项，否则会违反 `Ord`/`Eq` 一致性（OmniPaxos 的缺陷）。
/// - `Default` 是零轮次（`round = 0`），真实选举从 `round = 1` 开始，
///   故零轮次严格小于一切真实轮次，可表示「从未承诺」。
#[derive(Debug, Clone, Copy, Default)]
pub struct Ballot<N> {
    /// 配置代次，每次成员变更完成后 `+1`。
    ///
    /// 只用于收包过滤（`incoming >= current`），不参与排序。
    /// joint 期间两侧共享同一个 `config_id`。
    pub config_id: u64,
    /// 选举轮次，跨配置单调递增，永不回零。
    pub round: u64,
    /// 运维偏好（机房本地性）。只在 `round` 相等时起作用。
    pub priority: u32,
    /// 同轮次内的破平局者。
    pub node_id: N,
}

impl<N> Ballot<N> {
    /// 构造真实轮次。`round` 必须 `>= 1`（`0` 保留给「从未承诺」）。
    ///
    /// # Panics
    /// `round == 0` 时 panic —— 这会与 [`Default`] 的零轮次混淆。
    pub fn new(config_id: u64, round: u64, priority: u32, node_id: N) -> Self {
        assert!(round >= 1, "ballot round 0 is reserved for the zero ballot");
        Self {
            config_id,
            round,
            priority,
            node_id,
        }
    }

    /// 零轮次：表示「从未承诺」。
    ///
    /// 真实选举从 `round = 1` 开始，故它严格小于一切真实 ballot。
    /// **不需要 `N: Default`**：零 ballot 的 `node_id` / `priority` 从不参与比较
    /// （`round` 是主键，0 严格小于一切真实 round），所以这里造一个占位值即可。
    #[must_use]
    pub const fn zero() -> Self
    where
        N: crate::Empty,
    {
        Self {
            config_id: 0,
            round: 0,
            priority: 0,
            node_id: N::EMPTY,
        }
    }

    /// 是否为零轮次。
    pub fn is_zero(&self) -> bool {
        self.round == 0
    }

    /// 轮次。
    pub fn round(&self) -> u64 {
        self.round
    }

    /// 运维优先级。
    pub fn priority(&self) -> u32 {
        self.priority
    }
}

impl<N: Clone> Ballot<N> {
    /// 用同一节点换一个新轮次，保留 `priority` 与 `node_id`。
    #[must_use]
    pub fn with_round(&self, round: u64) -> Self {
        Self {
            config_id: self.config_id,
            round,
            priority: self.priority,
            node_id: self.node_id.clone(),
        }
    }
}

impl<N: Ord> PartialEq for Ballot<N> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl<N: Ord> Eq for Ballot<N> {}

impl<N: Ord> PartialOrd for Ballot<N> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<N: Ord> Ord for Ballot<N> {
    fn cmp(&self, other: &Self) -> Ordering {
        (self.round, self.priority, &self.node_id).cmp(&(
            other.round,
            other.priority,
            &other.node_id,
        ))
    }
}

impl<N: fmt::Display> fmt::Display for Ballot<N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}.{}.{}.{}",
            self.config_id, self.round, self.priority, self.node_id
        )
    }
}

#[cfg(feature = "serde")]
mod serde_impl {
    use super::Ballot;
    use serde::{Deserialize, Serialize};

    /// 线上格式：一个四字段的结构体。
    ///
    /// **不用 `#[derive]` + `#[serde(bound)]`**：`Serialize` 的 impl 里需要
    /// `Repr<&N>`（借出 `node_id` 避免 clone），而 derive 生成的 bound 是
    /// `&N: Serialize + for<'a> Deserialize<'a>` —— `&N` 从不实现 `Deserialize`，
    /// 编译直接失败。手写这两个 impl 是这里唯一干净的做法。
    impl<N: Serialize> Serialize for Ballot<N> {
        fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
            use serde::ser::SerializeStruct;
            let mut st = s.serialize_struct("Ballot", 4)?;
            st.serialize_field("config_id", &self.config_id)?;
            st.serialize_field("round", &self.round)?;
            st.serialize_field("priority", &self.priority)?;
            st.serialize_field("node_id", &self.node_id)?;
            st.end()
        }
    }

    impl<'de, N: Deserialize<'de>> Deserialize<'de> for Ballot<N> {
        fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            #[derive(Deserialize)]
            #[serde(rename = "Ballot", bound = "N: Deserialize<'de>")]
            struct Repr<N> {
                config_id: u64,
                round: u64,
                priority: u32,
                node_id: N,
            }
            let r = Repr::<N>::deserialize(d)?;
            Ok(Ballot {
                config_id: r.config_id,
                round: r.round,
                priority: r.priority,
                node_id: r.node_id,
            })
        }
    }
}
