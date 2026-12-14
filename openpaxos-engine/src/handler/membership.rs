//! 成员变更：learner + joint 两阶段（`DESIGN.md` D9、`PROTOCOL.md` §5.1）。
//!
//! # 为什么必须两阶段
//!
//! 单步切换（直接把 `voters` 换成新集合）在切换的瞬间存在**两个不相交的 quorum**：
//! 旧配置的多数派与新配置的多数派可以没有交集，于是同一个 index 能被两个不同的
//! leader 决定出两个值。joint 期间要求「同一个节点集合同时是 old 与 new 的 quorum」，
//! 两份配置的多数派在数学上被强制相交（`PROTOCOL.md` §2 第 3 条）。
//!
//! # 流程
//!
//! ```text
//! ① handle(goal)                → propose Config{Joint{old, new}}
//! ② joint 被 decide 之后         → 新节点作为 learner 追日志（不投票）
//! ③ follower 上的 advance_phase → 探测「全体新 voter 都追上了」就 propose Config{new}
//! ④ new 被 decide 之后          → 回执调用方
//! ```
//!
//! ②③ 的关键点：joint 阶段新节点已经是 **voter**（joint 的两侧都要 `voter_ids`），
//! 但它们没有历史日志。如果直接让它们参与 quorum，任何写都会因为它们的 `matched = 0`
//! 而永远凑不够 write quorum——集群写死。所以 joint 期间 leader 必须先把它们追平；
//! 追平之前它们的票不算数由 [`crate::handler::accept::try_advance_decided`] 里的
//! `matched` 自然表达（`matched` 不到就没有票），超时后用 `promote_ready` 判定。

use crate::action::{Action, Actions, LogOp};
use crate::engine::Engine;
use crate::state::PendingMembership;
use openpaxos_types::{
    ClusterConfig, Entry, LogBatch, PaxosTypeConfig, RespondError, Responder, StoredEntry,
};

/// joint 阶段追平判定的余量。
///
/// 不看「是否追平到 `decided_idx`」而看「落后不超过这个数」：leader 在追平期间仍在
/// 受理新写，`decided_idx` 一直在涨，要求精确追平是永远达不到的目标（追平那一刻又有新写）。
/// 留几条的余量在数学上是安全的：joint 的 quorum 判定不依赖「所有 voter 都追平」，
/// 只依赖「凑够数的 voter 有值」。余量的作用只是**减少无谓的慢节点参与**。
const CATCH_UP_SLACK: openpaxos_types::LogIndex = 8;

/// 受理一次成员变更。
///
/// 一次只允许一个在途变更（joint consensus 的两阶段本身就要串行）。
/// 目标配置的代次由调用方给；这里只校验「必须是当前代次 + 1」。
pub(crate) fn handle<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    goal: ClusterConfig<C>,
    respond: Responder<()>,
    acts: &mut Actions<C>,
) {
    if !eng.state.is_accepting() {
        respond.send(Err(RespondError::Dropped));
        return;
    }
    if eng.state.pending.membership.is_some() {
        respond.send(Err(RespondError::Busy));
        return;
    }
    // joint 未走完时**任何人**都不许再发起变更，包括本节点重启后成了 leader 的情况：
    // 那时 `pending.membership` 是空的（它是内存态），拦不住。凭配置本身就能判断——
    // 那是日志里已决定的真相。
    //
    // 判据必须**同时**看 `effective_config`（日志里最后一条配置）：joint 已写入日志
    // 但还没 decide 时，`committed_config` 仍是旧配置，只看它就会放行第二次变更，
    // 两条 joint 同时在途，`last_config` 被后一条覆盖，前一次变更永久卡住。
    if matches!(
        eng.state.effective_config.quorum,
        openpaxos_types::BothQuorums::Joint { .. }
    ) || matches!(
        eng.state.committed_config.quorum,
        openpaxos_types::BothQuorums::Joint { .. }
    ) {
        respond.send(Err(RespondError::Busy));
        return;
    }
    // 代次必须严格递增：沿用旧代次的配置会让过期包过滤失效。
    if goal.config_id <= eng.state.committed_config.config_id() {
        respond.send(Err(RespondError::Busy));
        return;
    }
    if eng.state.uncommitted() >= eng.config.max_uncommitted_suffix {
        respond.send(Err(RespondError::Busy));
        return;
    }

    // 目标配置必须能描述成「同一个节点集合同时满足两侧」的 joint：
    // 中间配置的 voter 是 old ∪ new，读/写规则取两侧交点。构造期校验在后面
    // （`ClusterConfig::with_learners` 会拒绝空规则与不相交的读写）。
    let old = eng.state.committed_config.clone();
    let Some(joint) = joint_transition(&old, &goal) else {
        respond.send(Err(RespondError::Busy));
        return;
    };

    let index = eng.state.accepted_idx + 1;
    let Some(ballot) = eng.state.leader_ballot() else {
        respond.send(Err(RespondError::Dropped));
        return;
    };
    let entry = StoredEntry {
        index,
        entry: Entry::Config(joint.clone()),
    };
    eng.state.accepted_idx = index;
    eng.state.last_index = eng.state.last_index.max(index);
    // 配置 entry 一旦写进本地日志，它就成为 `effective_config`（server state 用），
    // 同时记进 `last_config` 供 `decided_idx` 越过它时提升为 `committed_config`。
    // 走统一入口：三条写配置的路径（本函数 / `AcceptDecide` / `LogSuffix`）必须一致，
    // 漏一条就会让 follower 上的配置永不生效（quorum 永远按旧成员算）。
    eng.note_config_entries(std::slice::from_ref(&entry));
    eng.state.inflight_config = Some(goal.clone());
    acts.push(Action::Log(LogOp {
        batch: LogBatch {
            entries: vec![entry],
            accepted_ballot: Some(ballot),
            ..LogBatch::default()
        },
        io: crate::state::log_io(ballot, index, openpaxos_types::IoPurpose::Appended),
    }));
    eng.state.pending.membership = Some(PendingMembership {
        index,
        goal,
        respond,
    });
    eng.mark_new_accepted(index, index, ballot, acts);
    // 立即复制 joint 配置条目，不等下一次心跳周期。
    let peers: Vec<_> = eng
        .state
        .progress_of_peers()
        .into_iter()
        .filter(|id| id != &eng.node_id)
        .collect();
    for to in peers {
        eng.replicate_to(to, acts);
    }
}

/// 把「旧配置 → 目标配置」表示成一份 joint 中间配置。
///
/// 返回 `None` 表示这次变更不该走 joint（例如目标与当前完全相同）。调用方按
/// 「拒绝但不崩溃」处理——这是使用者传错了参数，不是协议违规。
///
/// joint 的形状：
/// - `voters` = old ∪ goal（**必须**是并集：`BothQuorums::validate` 要求规则覆盖的
///   id 集合恰好等于 voters，而 `Joint` 的 id 集合就是两侧并集）；
/// - `learners` = (old ∪ goal 的 learner) − voters；
/// - `quorum` = `Joint { old, new }`，两侧各自保留原配置的读写规则。
fn joint_transition<C: PaxosTypeConfig>(
    old: &ClusterConfig<C>,
    goal: &ClusterConfig<C>,
) -> Option<ClusterConfig<C>> {
    if old.voters == goal.voters && old.learners == goal.learners && old.quorum == goal.quorum {
        return None;
    }
    let mut voters = old.voters.clone();
    voters.extend(goal.voters.clone());
    // learner 直接取目标的：learner 不进任何 quorum，所以「提前丢掉旧 learner」
    // 不影响安全性；反之若把旧 learner 累加进来，被移出的 learner 会永远收日志
    // （它已经不在任何一份配置里，没人会去清它）。
    let mut learners = goal.learners.clone();
    learners.retain(|id, _| !voters.contains_key(id));
    let quorum = openpaxos_types::BothQuorums::Joint {
        old: Box::new(old.quorum.clone()),
        new: Box::new(goal.quorum.clone()),
    };
    // 代次必须**严格递增两次**：`promote_committed_config` 只在
    // `new.config_id > committed.config_id` 时把日志里的配置提升为 committed。
    // 若 joint 与 final 用同一个代次，final 永远提不上来——集群永久停在 joint。
    // 所以 joint 占 old+1，final 占 old+2，与调用方给的 `goal.config_id` 无关
    // （它只用来校验「你确实想变更到更新的代次」，见 `handle`）。
    let joint = ClusterConfig {
        config_id: old.next_generation(),
        voters,
        learners,
        quorum,
    };
    Some(joint)
}

/// joint 已 decide：若新一侧的 voter 都追上了，就提议最终配置。
///
/// 这是两阶段的第二阶段。触发点是「leader 推进 decided」的那一刻，因为只有 leader
/// 能提议，而 follower 必须等 leader 的 `AcceptDecide` 才可能让新配置进入日志。
///
/// 追平判定用 `matched`（已确认对方持有到哪），不看 `next_index`（那是「我打算发到哪」）。
/// 判据是 `matched + CATCH_UP_SLACK >= decided_idx`：留余量是因为 leader 在追平期间
/// 仍在受理新写，`decided_idx` 一直在涨，要求精确追平是永远达不到的目标。
pub(crate) fn maybe_finish_joint<C: PaxosTypeConfig>(eng: &mut Engine<C>, acts: &mut Actions<C>) {
    if !eng.state.is_accepting() {
        return;
    }
    // 克隆出需要的东西再动 `eng`：`committed_config.quorum` 的借用会跨越
    // 后面的可变操作（编译器 `error[E0502]`），而这里要读的只是两个 id 集合和一份规则。
    let (goal_ids, new_quorum) = match &eng.state.committed_config.quorum {
        openpaxos_types::BothQuorums::Joint { new, .. } => ((**new).ids(), (**new).clone()),
        openpaxos_types::BothQuorums::Single { .. } => return,
    };
    let new = &new_quorum;
    let new_voters: Vec<_> = new
        .ids()
        .into_iter()
        .filter(|id| *id != eng.node_id)
        .collect();

    // **先把复制跑起来，再判追平**。joint 刚 decide 时，leader 的 `progress` 表里
    // 根本没有新成员（它是按变更前的 `committed_config` 建的）——没有条目，
    // `replicate_to` 静默什么都不做，新成员永远收不到日志，追平判定永远为假，
    // 集群永久停在 joint（双 quorum，可用性减半，且成员变更永不完成）。
    eng.ensure_progress_for_voters();
    for to in &new_voters {
        eng.replicate_to(*to, acts);
    }

    let me = eng.node_id;
    let decided = eng.state.decided_idx;
    let caught_up = goal_ids.iter().all(|id| {
        if id == &me {
            return true;
        }
        eng.state
            .progress(id)
            .is_some_and(|p| p.matched.saturating_add(CATCH_UP_SLACK) >= decided)
    });
    if !caught_up {
        return;
    }

    // 最终配置：voters/learners 与 joint 相同，但规则换成新一侧的单份。
    // **不能**换成 `goal`：joint 期间可能有另一次变更被 decide（`pending.membership`
    // 只挡本节点受理的，挡不住别的 leader 写进来的），此时日志里最后一条配置才是真相。
    // 这里的 `new` 就是它。
    let final_config = ClusterConfig {
        // joint 占 old+1，final 必须占 old+2：代次不递增，`promote_committed_config`
        // 会认为「日志里的配置不比我新」，最终配置永远不生效。
        config_id: eng.state.committed_config.config_id + 1,
        voters: eng
            .state
            .committed_config
            .voters
            .iter()
            .filter(|(id, _)| goal_ids.contains(id))
            .map(|(id, node)| (*id, node.clone()))
            .collect(),
        // learner 沿用 joint 里的那一份（= 目标配置的 learners，见 `joint_transition`）。
        learners: eng.state.committed_config.learners.clone(),
        quorum: new_quorum.clone(),
    };
    // 早退判据是**整份配置**相等，不是 voters 相等。joint → final 的 voter 集合
    // 通常一模一样（joint 的 voters 本来就是 old ∪ new），变化的是 `quorum`
    // （Joint 两份规则 → 单份）和 `config_id`。只比 voters 会让第二阶段永不发起，
    // 集群永久停在 joint。这是本测试抓到的第三个真缺陷。
    if final_config.voters.is_empty() || final_config == eng.state.committed_config {
        return;
    }
    // 幂等：已经在日志里写过最终配置（还没 decide）就不要重复写。
    if eng
        .state
        .last_config
        .as_ref()
        .is_some_and(|(index, c)| *index > eng.state.decided_idx && *c == final_config)
    {
        return;
    }

    let index = eng.state.accepted_idx + 1;
    let Some(ballot) = eng.state.leader_ballot() else {
        return;
    };
    let entry = StoredEntry {
        index,
        entry: Entry::Config(final_config),
    };
    eng.state.accepted_idx = index;
    eng.state.last_index = eng.state.last_index.max(index);
    eng.note_config_entries(std::slice::from_ref(&entry));
    acts.push(Action::Log(LogOp {
        batch: LogBatch {
            entries: vec![entry],
            accepted_ballot: Some(ballot),
            ..LogBatch::default()
        },
        io: crate::state::log_io(ballot, index, openpaxos_types::IoPurpose::Appended),
    }));
    eng.mark_new_accepted(index, index, ballot, acts);
    for to in eng.state.progress_of_peers() {
        eng.replicate_to(to, acts);
    }
}
