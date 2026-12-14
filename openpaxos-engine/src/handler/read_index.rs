//! 线性读：read-quorum 探测（`DESIGN.md` D11、`PROTOCOL.md` §5）。
//!
//! # 为什么必须探测，而不是直接用 `decided_idx`
//!
//! leader 的 `decided_idx` 只证明**它自己**知道些什么。一个被分区隔离的旧 leader
//! 仍会认为自己是 leader、仍有一个合法的 `decided_idx`，但它已经错过了多数派在此期间
//! 决定的值。直接拿本地水位服务读，就会返回**陈旧数据**——这在「配置中心读配置」
//! 这类场景里是数据事故，不是延迟问题。
//!
//! 探测的作用是让 leader 用一次网络往返证明「在我说这句话的时刻，我仍能触达 read quorum」，
//! 从而排除被隔离的可能。**不用 lease**：lease 依赖时钟同步假设（`PROTOCOL.md:134`），
//! 本库不引入未验证的时钟假设。
//!
//! # 本轮次的水位取哪个
//!
//! 取**所有应答里最大的 `decided_idx`**，再用 `min(本地 accepted_idx)` 夹一次。
//! 取 max 是关键：read quorum 与最近一次的 write quorum 相交（Q1），因此应答者中
//! 至少有一个持有最新已决定的值；它的 `decided_idx` 就是「已经确定的真相」的下界。
//! 若只取本地水位，就退化成「本地读」，探测白做。

use crate::action::{Action, Actions, NetOp, RespondOp};
use crate::engine::Engine;
use crate::handler;
use crate::state::{PendingFollowerRead, PendingRead};
use openpaxos_types::{
    BallotOf, LogIndex, Message, NodeIdOf, NotAcceptedReason, PaxosTypeConfig, ReadState,
    RespondError, Responder,
};

/// 发起一次线性读。
pub(crate) fn handle<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    respond: Responder<ReadState<C>>,
    acts: &mut Actions<C>,
) {
    handle_batch(eng, vec![respond], acts);
}

/// 批量发起线性读：
/// - Leader 侧：若启用 Lease Read 且租约有效，**0 RTT 本地直接返回**；否则共享单次 `ReadProbe`；
/// - Follower 侧：若启用 Follower Read 且已知活跃 Leader，合并为单条 `ReadIndexReq` 向 Leader 申请水位，
///   待本地状态机 `last_applied >= index` 后立即放行。
pub(crate) fn handle_batch<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    responds: Vec<Responder<ReadState<C>>>,
    acts: &mut Actions<C>,
) {
    if responds.is_empty() {
        return;
    }
    if eng.state.pending.len() >= eng.config.max_pending_requests {
        for respond in responds {
            respond.send(Err(RespondError::Busy));
        }
        return;
    }
    if !eng.state.is_accepting() {
        // Follower Read 路径：向已知 Leader 申请线性水位。
        if eng.config.enable_follower_read
            && let Some((leader_id, leader_ballot)) = eng.peer_leader
            && leader_id != eng.node_id
        {
            let req_id = eng.next_read_id();
            eng.state.pending.follower_reads.insert(
                req_id,
                PendingFollowerRead {
                    responds,
                    target: None,
                },
            );
            acts.push(Action::Net(NetOp::Send {
                to: leader_id,
                msg: Message::ReadIndexReq {
                    ballot: leader_ballot,
                    req_id,
                },
            }));
            return;
        }
        for respond in responds {
            respond.send(Err(RespondError::Dropped));
        }
        return;
    }
    let Some(ballot) = eng.state.leader_ballot() else {
        for respond in responds {
            respond.send(Err(RespondError::Dropped));
        }
        return;
    };

    // 0-RTT Leader Lease Read 快路径：多数派租约仍有效，无需任何网络往返！
    if eng.is_lease_valid() {
        let state = ReadState {
            index: eng.state.decided_idx,
            ballot,
        };
        for respond in responds {
            acts.push(Action::Respond(RespondOp::Read {
                state: state.clone(),
                respond,
            }));
        }
        return;
    }

    start_read_probe(eng, ballot, responds, Vec::new(), acts);
}

/// Leader 收到 Follower 发来的 `ReadIndexReq`：优先走 0-RTT 租约直回，否则走 `ReadProbe`。
pub(crate) fn on_read_index_req<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    from: NodeIdOf<C>,
    ballot: BallotOf<C>,
    req_id: u64,
    acts: &mut Actions<C>,
) {
    let Some(lb) = eng.state.leader_ballot() else {
        return;
    };
    if !eng.state.is_accepting() || ballot != lb {
        acts.push(Action::Net(NetOp::Send {
            to: from,
            msg: Message::NotAccepted {
                ballot: eng.state.promised,
                reason: NotAcceptedReason::BallotTooLow,
            },
        }));
        return;
    }
    if eng.is_lease_valid() {
        acts.push(Action::Net(NetOp::Send {
            to: from,
            msg: Message::ReadIndexResp {
                ballot: lb,
                req_id,
                index: eng.state.decided_idx,
            },
        }));
        return;
    }
    start_read_probe(eng, lb, Vec::new(), vec![(from, req_id)], acts);
}

/// Follower 收到 Leader 返回的 `ReadIndexResp`：若本地已应用到该水位立刻应答，否则挂起等待 `Applied`。
pub(crate) fn on_read_index_resp<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    _from: NodeIdOf<C>,
    ballot: BallotOf<C>,
    req_id: u64,
    index: LogIndex,
    acts: &mut Actions<C>,
) {
    if ballot < eng.state.promised {
        return;
    }
    let state = ReadState { index, ballot };
    if eng.last_applied >= index {
        if let Some(fr) = eng.state.pending.follower_reads.remove(&req_id) {
            for respond in fr.responds {
                acts.push(Action::Respond(RespondOp::Read {
                    state: state.clone(),
                    respond,
                }));
            }
        }
        return;
    }
    if let Some(fr) = eng.state.pending.follower_reads.get_mut(&req_id) {
        fr.target = Some(state);
    }
    if eng.state.decided_idx >= index {
        Engine::request_apply(eng.state.decided_idx, acts);
    }
}

/// 在状态机推进 `last_applied` 后释放所有水位已追平的 Follower Read。
pub(crate) fn drain_ready_follower_reads<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    acts: &mut Actions<C>,
) {
    if eng.state.pending.follower_reads.is_empty() {
        return;
    }
    let applied = eng.last_applied;
    let ready_keys: Vec<u64> = eng
        .state
        .pending
        .follower_reads
        .iter()
        .filter(|(_, fr)| fr.target.as_ref().is_some_and(|st| st.index <= applied))
        .map(|(&k, _)| k)
        .collect();
    for k in ready_keys {
        if let Some(fr) = eng.state.pending.follower_reads.remove(&k)
            && let Some(state) = fr.target
        {
            for respond in fr.responds {
                acts.push(Action::Respond(RespondOp::Read {
                    state: state.clone(),
                    respond,
                }));
            }
        }
    }
}

fn start_read_probe<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    ballot: BallotOf<C>,
    responds: Vec<Responder<ReadState<C>>>,
    remote_requesters: Vec<(NodeIdOf<C>, u64)>,
    acts: &mut Actions<C>,
) {
    let key = eng.next_read_id();
    let at = ReadState {
        index: eng.state.decided_idx,
        ballot,
    };
    eng.state.pending.reads.insert(
        key,
        PendingRead {
            at,
            granted: Vec::new(),
            responds,
            remote_requesters,
        },
    );

    if eng
        .state
        .active_config()
        .quorum
        .is_read_quorum([&eng.node_id])
    {
        handler::accept::respond_read(eng, key, acts);
        return;
    }
    let targets: Vec<NodeIdOf<C>> = eng
        .state
        .active_config()
        .voter_ids()
        .into_iter()
        .filter(|id| id != &eng.node_id)
        .collect();
    for to in targets {
        acts.push(Action::Net(NetOp::Send {
            to,
            msg: Message::ReadProbe { ballot, round: key },
        }));
    }
}

/// 收到 `ReadProbe`：在 `ballot >= promised` 时回报自己的 `decided_idx`。
///
/// **不推进 `promised`、不重置选举定时器**：探测不是投票，也不是权威证明。
/// 让探测抬高 `promised` 会让一个即将被淘汰的 leader 靠读请求维持住自己的轮次；
/// 让它重置选举定时器则等于把读流量当成心跳，同样会压住健康的重新选举。
pub(crate) fn on_probe<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    from: NodeIdOf<C>,
    ballot: BallotOf<C>,
    round: u64,
    acts: &mut Actions<C>,
) {
    // ballot 太旧：本节点已承诺更高的一轮，不能替旧 leader 作证。
    // 回一条 `NotAccepted` 而不是沉默——沉默会让旧 leader 白等到超时。
    if ballot < eng.state.promised {
        acts.push(Action::Net(NetOp::Send {
            to: from,
            msg: Message::NotAccepted {
                ballot,
                reason: openpaxos_types::NotAcceptedReason::BallotTooLow,
            },
        }));
        return;
    }
    acts.push(Action::Net(NetOp::Send {
        to: from,
        msg: Message::ReadProbeAck {
            ballot,
            round,
            decided_idx: eng.state.decided_idx,
        },
    }));
}

/// 收到 `ReadProbeAck`：计票，齐了就交回水位。
pub(crate) fn on_probe_ack<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    from: NodeIdOf<C>,
    ballot: BallotOf<C>,
    round: u64,
    decided_idx: LogIndex,
    acts: &mut Actions<C>,
) {
    // 只认本轮 ballot 的应答：旧轮的探测在新 leader 眼里没有意义（它可能已决定更多值）。
    if eng.state.leader_ballot() != Some(ballot) || !eng.state.is_accepting() {
        return;
    }
    // 刷新该 peer 租约确认时间。
    eng.record_peer_ack(from);
    let is_voter = eng.state.active_config().is_voter(&from);
    let Some(pending) = eng.state.pending.reads.get_mut(&round) else {
        return;
    };
    if pending.at.ballot != ballot {
        return;
    }
    pending.at.index = pending.at.index.max(decided_idx);
    if is_voter && !pending.granted.contains(&from) {
        pending.granted.push(from);
    }
    // 零堆分配判定 read quorum（直接基于 `std::iter::once(&self)` + `pending.granted`）。
    let me = eng.node_id;
    let quorum_reached = eng.state.pending.reads.get(&round).is_some_and(|p| {
        eng.state
            .active_config()
            .quorum
            .is_read_quorum(std::iter::once(&me).chain(p.granted.iter()))
    });
    if quorum_reached {
        handler::accept::respond_read(eng, round, acts);
    }
}
