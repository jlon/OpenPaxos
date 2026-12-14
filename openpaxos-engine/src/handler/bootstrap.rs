//! 空集群自举：写下第一条配置，**不推进** `decided_idx`。
//!
//! # 为什么不能走正常写路径
//!
//! 正常写要求 `is_accepting()`（leader 且已进 `Accept` 阶段），而空集群没有 leader——
//! 没有配置就没有 voter，`start_candidacy` 的「自己在配置里才能竞选」永远为假。
//! 所以自举只能在共识之外完成，与 openraft 的 `initialize` 同构
//! （`refs/openraft/src/engine/engine_impl.rs:238`：校验完直接 `append_entries`）。
//!
//! # 为什么不顺手把 `decided_idx` 推到 1
//!
//! 那样两个节点各自用不同的成员集合自举时，各自本地「决定」了索引 1 上的两个不同值，
//! 谁也不知道对方存在——集群静默劈成两半，两个 leader 都能受理写。引擎看不到条目
//! 内容（D13），**无法**检测这种分歧，所以不能替共识做决定。
//!
//! 代价是自举后 `committed_config` 仍为空，而竞选资格依赖它。解法在
//! [`NodeState::active_config`](crate::state::NodeState::active_config)：尚未决定任何配置时，
//! quorum 与成员判定回退到 `effective_config`（= 刚写进去的那条）。这与 openraft 的规则
//! 一致——其 `MembershipState` 文档原文：*Voting and quorum checks use only the
//! effective membership*。
//!
//! # 为什么不用 `IoPurpose::Appended`
//!
//! 回执类型不同（`Responder<LogIndex>` vs `Responder<WriteResult<C>>`），而且失败语义
//! 不同：追加失败是「重试或放弃这一批」，自举失败是「集群还没起来」。共用一种 purpose
//! 会让 `io_done` 必须靠 `bootstrap_slot` 是否为空去猜，那正是 R4 类隐性耦合。

use crate::action::{Action, Actions, LogOp};
use crate::engine::Engine;
use crate::state::log_io;
use openpaxos_types::{
    ClusterConfig, Entry, InitializeError, IoPurpose, LogBatch, LogIndex, PaxosTypeConfig,
    Responder, StoredEntry,
};

/// 自举成功后配置所在的索引。恒为 1：它前面不可能有日志。
const FIRST_INDEX: LogIndex = 1;

/// 写下第一条 [`Entry::Config`]，让空集群能选出 leader。
pub(crate) fn handle<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    config: ClusterConfig<C>,
    respond: Responder<LogIndex, InitializeError>,
    acts: &mut Actions<C>,
) {
    let Err(error) = check(eng, &config) else {
        // 合法：继续往下写。
        return write(eng, config, respond, acts);
    };
    respond.send(Err(error));
}

/// 校验并写下配置。拆出来只是为了让 [`handle`] 的早退读起来是一条直线。
fn write<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    config: ClusterConfig<C>,
    respond: Responder<LogIndex, InitializeError>,
    acts: &mut Actions<C>,
) {
    // 代次归零：自举是第 0 代。让调用方填只会引入错值，而 `config_id` 的唯一作用是
    // 过滤过期包（`handler::recv`），填错会让集群收不到自己的消息。
    let target = ClusterConfig {
        config_id: 0,
        ..config
    };
    let ballot = eng.state.promised;
    let stored = StoredEntry {
        index: FIRST_INDEX,
        entry: Entry::Config(target),
    };

    // 同时更新 `effective_config` 与 `last_config`。前者正是自举窗口里 quorum 判定的
    // 依据（`NodeState::active_config`），漏掉它节点会永远当不上 leader。
    eng.note_config_entries(std::slice::from_ref(&stored));
    eng.state.accepted_idx = FIRST_INDEX;
    eng.state.last_index = eng.state.last_index.max(FIRST_INDEX);
    acts.push(Action::Log(LogOp {
        batch: LogBatch {
            entries: vec![stored],
            accepted_ballot: Some(ballot),
            ..LogBatch::default()
        },
        io: log_io(ballot, FIRST_INDEX, IoPurpose::Bootstrapped),
    }));

    // 落盘后才回执：在返回 `Ok` 之后崩溃会让「集群已初始化」变成谎言，
    // 而调用方通常据此认为可以开始收流量。
    eng.bootstrap_slot = Some(respond);
}

/// 自举的前置条件。
///
/// 三条都不是保守：违反任何一条都会让这个节点**永远**当不上 leader，
/// 而调用方会以为初始化成功。
fn check<C: PaxosTypeConfig>(
    eng: &Engine<C>,
    config: &ClusterConfig<C>,
) -> Result<(), InitializeError> {
    if eng.state.last_index != 0 || eng.state.last_config.is_some() {
        // 已经有日志了。再写一条配置会与既有内容并存，`promote_committed_config`
        // 只在代次更大时提升，索引 1 上的新配置可能永远不生效。
        return Err(InitializeError::LogNotEmpty);
    }
    if config.voters.is_empty() {
        // `ClusterConfig::with_learners` 已拒绝空 voter 集；能走到这里的是手工构造的
        // 结构体字面量。仍然挡一次：空配置的集群永久无 leader。
        return Err(InitializeError::EmptyConfig);
    }
    if !config.voters.contains_key(&eng.node_id) {
        // 与 `LogNotEmpty` 分开：那条重试也没用（要清日志），这条改配置就能修好。
        return Err(InitializeError::NotAMember);
    }
    Ok(())
}
