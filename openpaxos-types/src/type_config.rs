//! 类型配置：把使用者的六个关联类型绑定到全部公共类型上。

use core::fmt::{Debug, Display};
use core::hash::Hash;
use core::ops::Add;
use std::time::Duration;

/// 业务命令。
///
/// blanket impl：`NodeId = u64` 这类写法受孤儿规则保护（使用者无法为自己的 crate 之外的类型
/// 实现本 trait），所以约束只能靠 supertrait 表达。
pub trait Cmd: Clone + Debug + Send + Sync + 'static {}
impl<T: Clone + Debug + Send + Sync + 'static> Cmd for T {}

/// `client_write` 的回执。
pub trait CmdResult: Clone + Debug + Send + Sync + 'static {}
impl<T: Clone + Debug + Send + Sync + 'static> CmdResult for T {}

/// 节点标识。`Display` 是为了日志里能直接打印 ballot。
///
/// **要求 `Copy`**：`Ballot<C::NodeId>` 会被引擎按值传来传去（每条消息、每个 handler），
/// 若 `NodeId` 不是 `Copy`，则每个 ballot 都要 `clone()`，几百处模板代码换不来任何表达力。
/// 代价：`String` 不能直接当 `NodeId`（用 `u64` 或驻留后的整数 id 代替）。
pub trait NodeId:
    Ord + Clone + Copy + Debug + Display + Hash + Empty + Send + Sync + 'static
{
}
impl<T: Ord + Clone + Copy + Debug + Display + Hash + Empty + Send + Sync + 'static> NodeId for T {}

/// 「有一个占位值」的最小约束。
///
/// 只用来造零 ballot 的占位 `node_id`：它与 `Default` 的区别是**不要求**「有意义的默认值」——
/// 零 ballot 的 `node_id` 从不被读，只求类型上有个值可填。`u64` 取 0、`String` 取空串，
/// 都不影响任何比较（`round = 0` 已严格小于一切真实 ballot）。
pub trait Empty {
    /// 占位值。
    const EMPTY: Self;
}

macro_rules! impl_empty {
    ($($t:ty => $v:expr),* $(,)?) => { $(impl Empty for $t { const EMPTY: Self = $v; })* };
}
impl_empty! {
    u8 => 0, u16 => 0, u32 => 0, u64 => 0, u128 => 0, usize => 0,
    i8 => 0, i16 => 0, i32 => 0, i64 => 0, i128 => 0, isize => 0,
}
impl Empty for String {
    const EMPTY: Self = String::new();
}
impl Empty for &'static str {
    const EMPTY: Self = "";
}

/// 节点元信息（地址、机房等）。
pub trait Node: Eq + Clone + Debug + Send + Sync + 'static {}
impl<T: Eq + Clone + Debug + Send + Sync + 'static> Node for T {}

/// 时钟读数。需要 `Ord` 比较 deadline，`Add<Duration>` 计算 deadline。
///
/// 要求可直接与 `Duration` 相加：引擎里到处是 `now + timeout`，若让使用者另提供
/// `fn add_instant` 就变成一个永远只有一种实现的多余抽象。
///
/// 时钟的原点由**调用方**提供，不在这里。
///
/// 曾经试过加 `fn epoch() -> Self` 并让 `T: From<u64>` 自动实现——但默认关联类型是
/// `std::time::Instant`，它既没有 `From<u64>` 也没有 `Default`（`error[E0277]:
/// the trait bound std::time::Instant: Instant is not satisfied`，doctest 直接失败）。
/// 任何「凭空造一个当前时刻」的方案都会在 `std::time::Instant` 上破产，
/// 所以 `Engine::new` 接受一个 `now: InstantOf<C>` 参数，由 `Paxos::start` 从
/// `LogStore` 恢复后传入（那时它已经是真实时钟）。
pub trait Instant:
    Copy + Ord + Debug + Add<Duration, Output = Self> + Send + Sync + 'static
{
}
impl<T: Copy + Ord + Debug + Add<Duration, Output = T> + Send + Sync + 'static> Instant for T {}

/// 错误来源标注，便于把 `IoError` 归因到具体组件。
pub trait ErrorSource: Clone + Debug + Send + Sync + 'static {}
impl<T: Clone + Debug + Send + Sync + 'static> ErrorSource for T {}

/// 业务快照的载荷类型。
///
/// `serde` feature 关闭时不要求可序列化；开启后由 `Snapshot<C, D>` 的 impl 追加约束。
pub trait SnapshotData: Clone + Debug + Send + Sync + 'static {}
impl<T: Clone + Debug + Send + Sync + 'static> SnapshotData for T {}

/// 一次部署的类型绑定。
///
/// 由 [`declare_paxos_types!`](crate::declare_paxos_types) 生成，或手写 impl。
///
/// 要求 `Copy + Default + Eq` 是因为它只承载类型（零大小），
/// 且引擎状态机需要能廉价复制与比较。
pub trait PaxosTypeConfig:
    Sized + Send + Sync + Debug + Clone + Copy + Default + Eq + PartialEq + 'static
{
    /// 业务命令。
    type Cmd: Cmd;
    /// 业务回执。
    type CmdResult: CmdResult;
    /// 节点标识。
    type NodeId: NodeId;
    /// 节点元信息。
    type Node: Node;
    /// 时钟读数。
    type Instant: Instant;
    /// 错误来源。
    type ErrorSource: ErrorSource;
}

/// `C::NodeId` 的简写。
pub type NodeIdOf<C> = <C as PaxosTypeConfig>::NodeId;
/// `C::Cmd` 的简写。
pub type CmdOf<C> = <C as PaxosTypeConfig>::Cmd;
/// `C::CmdResult` 的简写。
pub type CmdResultOf<C> = <C as PaxosTypeConfig>::CmdResult;
/// `C::Node` 的简写。
pub type NodeOf<C> = <C as PaxosTypeConfig>::Node;
/// `C::Instant` 的简写。
pub type InstantOf<C> = <C as PaxosTypeConfig>::Instant;

/// 基础节点类型：只有 id，没有额外元信息。
#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BasicNode;

/// 声明一个 [`PaxosTypeConfig`]。
///
/// 未指定的关联类型取默认值：`Cmd = ()`、`CmdResult = ()`、`NodeId = u64`、
/// `Node = BasicNode`、`Instant = std::time::Instant`、`ErrorSource = &'static str`。
///
/// 用递归累加（TT munching）而不是一串 `$(...)?` 可选组：`ty` 片段不能作为可选组的
/// 结尾（`error: unexpected end of macro invocation`），累加器逐项填入六个槽位。
///
/// ```
/// use openpaxos_types::{declare_paxos_types, CmdOf, NodeIdOf};
///
/// declare_paxos_types! { pub TestConfig { Cmd = String, CmdResult = usize } }
///
/// let _: CmdOf<TestConfig> = String::new();
/// let _: NodeIdOf<TestConfig> = 7u64; // NodeId 未指定，取默认
/// ```
///
/// 名字前的 `#[doc]` / `#[derive]` 会被原样转发给生成的类型——没有这一条，
/// 使用者在自己的 crate 里写 `///` 会得到 `error: no rules expected #`。
#[macro_export]
macro_rules! declare_paxos_types {
    ($(#[$meta:meta])* $vis:vis $name:ident { $($rest:tt)* }) => {
        $crate::__declare_paxos_types! {
            @accum [$($meta)*] [$vis $name] [()] [()] [u64] [$crate::BasicNode] [::std::time::Instant] [&'static str]
            @rest $($rest)*
        }
    };
    ($(#[$meta:meta])* $vis:vis $name:ident $(, $($rest:tt)*)?) => {
        $crate::__declare_paxos_types! {
            @accum [$($meta)*] [$vis $name] [()] [()] [u64] [$crate::BasicNode] [::std::time::Instant] [&'static str]
            @rest $($($rest)*)?
        }
    };
}

/// [`declare_paxos_types!`] 的内部累加器，不要直接调用。
#[doc(hidden)]
#[macro_export]
macro_rules! __declare_paxos_types {
    (@accum [$($meta:tt)*] [$vis:vis $name:ident] [$cmd:ty] [$res:ty] [$nid:ty] [$node:ty] [$inst:ty] [$err:ty] @rest) => {
        $(#[$meta])*
        #[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        $vis struct $name;

        impl $crate::PaxosTypeConfig for $name {
            type Cmd = $cmd;
            type CmdResult = $res;
            type NodeId = $nid;
            type Node = $node;
            type Instant = $inst;
            type ErrorSource = $err;
        }
    };
    (@accum [$($meta:tt)*] [$vis:vis $name:ident] [$cmd:ty] [$res:ty] [$nid:ty] [$node:ty] [$inst:ty] [$err:ty] @rest Cmd = $v:ty $(, $($rest:tt)*)?) => {
        $crate::__declare_paxos_types! { @accum [$($meta)*] [$vis $name] [$v] [$res] [$nid] [$node] [$inst] [$err] @rest $($($rest)*)? }
    };
    (@accum [$($meta:tt)*] [$vis:vis $name:ident] [$cmd:ty] [$res:ty] [$nid:ty] [$node:ty] [$inst:ty] [$err:ty] @rest CmdResult = $v:ty $(, $($rest:tt)*)?) => {
        $crate::__declare_paxos_types! { @accum [$($meta)*] [$vis $name] [$cmd] [$v] [$nid] [$node] [$inst] [$err] @rest $($($rest)*)? }
    };
    (@accum [$($meta:tt)*] [$vis:vis $name:ident] [$cmd:ty] [$res:ty] [$nid:ty] [$node:ty] [$inst:ty] [$err:ty] @rest NodeId = $v:ty $(, $($rest:tt)*)?) => {
        $crate::__declare_paxos_types! { @accum [$($meta)*] [$vis $name] [$cmd] [$res] [$v] [$node] [$inst] [$err] @rest $($($rest)*)? }
    };
    (@accum [$($meta:tt)*] [$vis:vis $name:ident] [$cmd:ty] [$res:ty] [$nid:ty] [$node:ty] [$inst:ty] [$err:ty] @rest Node = $v:ty $(, $($rest:tt)*)?) => {
        $crate::__declare_paxos_types! { @accum [$($meta)*] [$vis $name] [$cmd] [$res] [$nid] [$v] [$inst] [$err] @rest $($($rest)*)? }
    };
    (@accum [$($meta:tt)*] [$vis:vis $name:ident] [$cmd:ty] [$res:ty] [$nid:ty] [$node:ty] [$inst:ty] [$err:ty] @rest Instant = $v:ty $(, $($rest:tt)*)?) => {
        $crate::__declare_paxos_types! { @accum [$($meta)*] [$vis $name] [$cmd] [$res] [$nid] [$node] [$v] [$err] @rest $($($rest)*)? }
    };
    (@accum [$($meta:tt)*] [$vis:vis $name:ident] [$cmd:ty] [$res:ty] [$nid:ty] [$node:ty] [$inst:ty] [$err:ty] @rest ErrorSource = $v:ty $(, $($rest:tt)*)?) => {
        $crate::__declare_paxos_types! { @accum [$($meta)*] [$vis $name] [$cmd] [$res] [$nid] [$node] [$inst] [$v] @rest $($($rest)*)? }
    };
}
