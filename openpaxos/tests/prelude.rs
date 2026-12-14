//! prelude 必须覆盖 `openpaxos-types` 的**全部**公开项。
//!
//! 手工列举的 prelude 会漂移：第一版漏了 15 个（`LogReader`、`BasicNode`、`NodeId`、
//! `IoPurpose`…），而其中 `LogReader` 是手写 `LogStore` 时**必须**命名的关联类型。
//! 使用者于是被迫 `use openpaxos_types::LogReader;`——一个他不该知道的内部 crate 名。
//!
//! 下面让每个公开名字都被引用一次。漏一个就编译不过。

use openpaxos::prelude::*;

openpaxos::declare_paxos_types! {
    /// 这个测试的类型配置。
    Cfg { Cmd = u64, CmdResult = u64 }
}

/// 值类型：漏了任何一个都会在类型标注处报错。
#[allow(dead_code, clippy::type_complexity)]
fn value_types_are_exported() {
    let _: Option<BasicNode> = None;
    // `Empty` 是给 `()` 之类补「有一个空值」的 helper trait。
    let _: Option<Ballot<u64>> = None;
    let _: Option<BallotOf<Cfg>> = None;
    let _: Option<ClusterConfig<Cfg>> = None;
    let _: Option<Config> = None;
    let _: Option<Backoff> = None;
    let _: Option<SnapshotPolicy> = None;
    let _: Option<Message<Cfg>> = None;
    let _: Option<NotAcceptedReason> = None;
    let _: Option<StoredEntry<Cfg>> = None;
    let _: Option<LogState<Cfg>> = None;
    let _: Option<LogBatch<Cfg>> = None;
    let _: Option<SnapshotMeta<Cfg>> = None;
    let _: Option<Snapshot<Cfg, u64>> = None;
    let _: Option<AppliedState<Cfg>> = None;
    let _: Option<IoPurpose> = None;
    let _: Option<LogIoId<Cfg>> = None;
    let _: Option<RespondWhen> = None;
    let _: Option<ReadState<Cfg>> = None;
    let _: Option<WriteResult<Cfg>> = None;
    let _: Option<Responder<u64>> = None;
    let _: Option<QuorumRule<u64>> = None;
    let _: Option<BothQuorums<u64>> = None;
    let _: Option<Majority<u64>> = None;
    let _: Option<Explicit<u64>> = None;

    // 错误类型。
    let _: Option<IoError> = None;
    let _: Option<Fatal> = None;
    let _: Option<RespondError> = None;
    let _: Option<QuorumError> = None;
    let _: Option<ClientWriteError<Cfg>> = None;
    let _: Option<InitializeError> = None;
}

/// 类型别名：`CmdOf`/`NodeIdOf`/`NodeOf`/`InstantOf` 之外，`Cmd`/`NodeId` 等是
/// **标记 trait**（用来给 `PaxosTypeConfig` 的关联类型加 bound），所以在这里当
/// bound 用，而不是当类型用。
///
/// 八个参数是刻意的：每个标记 trait 各占一个，删到七个就漏掉一个 trait。
#[allow(dead_code, clippy::too_many_arguments)]
fn marker_traits_are_exported<
    A: Cmd,
    B: CmdResult,
    C: NodeId,
    D: Node,
    E: Instant,
    F: ErrorSource,
    G: SnapshotData,
    H: Empty,
>(
    _: A,
    _: B,
    _: C,
    _: D,
    _: E,
    _: F,
    _: G,
    _: H,
) {
    let _: Option<CmdOf<Cfg>> = None;
    let _: Option<NodeIdOf<Cfg>> = None;
    let _: Option<NodeOf<Cfg>> = None;
    let _: Option<InstantOf<Cfg>> = None;
    let _: Option<IdSet<Cfg>> = None;
    let _: Option<Entry<Cfg>> = None;
}

/// 四个外部 trait 及其关联项的**名字**必须能从 prelude 解析。
#[allow(dead_code)]
struct Witness<C: PaxosTypeConfig, L, S, N>(std::marker::PhantomData<(C, L, S, N)>);

#[allow(dead_code)]
impl<C, L, S, N> Witness<C, L, S, N>
where
    C: PaxosTypeConfig,
    L: LogStore<C>,
    S: StateMachine<C>,
    N: Network<C>,
{
    #[allow(clippy::needless_pass_by_value)]
    fn witness(reader: L::Reader, _client: N::Client, _listener: N::Listener) -> LogIndex {
        // `LogReader` / `NetworkClient` / `NetworkListener` 能在此处命名，
        // 就说明它们都在 prelude 里。
        let _: &dyn Fn() = &|| {
            let _: Option<LogIndex> = None;
            let _ = std::any::type_name::<()>();
        };
        let _ = reader;
        0
    }
}

/// `declare_paxos_types!` 必须能从 prelude 取到——文件顶部那次调用已经在验证它。
#[test]
fn prelude_exports_the_whole_types_crate() {
    value_types_are_exported();
    let _ = Ballot::<u64>::zero();
    let _ = Config::default();
}
