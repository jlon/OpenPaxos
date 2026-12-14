//! 内置多组参照适配器：内存多组存储/状态机、分段跨组 WAL 存储、内存/真实 TCP 多路复用网络。

use crate::traits::{
    GroupId, MultiLogReader, MultiLogStore, MultiNetwork, MultiNetworkClient, MultiNetworkListener,
    MultiStateMachine,
};
pub use crate::wal::{WalMultiLog, WalMultiOptions, WalMultiReader};
use bincode::Options as _;
use openpaxos_types::auth::{HandshakeClaims, generate_nonce, sign_handshake, verify_handshake};
use openpaxos_types::wire::{
    CURRENT_WIRE_VERSION, MIN_SUPPORTED_WIRE_VERSION, WireEnvelope, negotiate_version,
};
use openpaxos_types::{
    AppliedState, Ballot, CmdOf, CmdResultOf, Entry, IoError, LogBatch, LogIndex, LogState,
    Message, NodeIdOf, NodeOf, PaxosTypeConfig, Snapshot, SnapshotMeta, StoredEntry,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::net::SocketAddr;
use std::ops::Range;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufWriter};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;

const MAX_FRAME_LEN: u32 = 64 * 1024 * 1024;
const TCP_CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

fn storage_err(msg: impl std::fmt::Display) -> IoError {
    IoError::Storage(msg.to_string().into())
}

fn transport_err(msg: impl std::fmt::Display) -> IoError {
    IoError::Transport(msg.to_string().into())
}

fn codec() -> impl bincode::Options {
    bincode::DefaultOptions::new().with_limit(u64::from(MAX_FRAME_LEN))
}

// ───────────────────────── 单组内存状态内核（Mem & WAL 共用） ─────────────────────────

struct GroupLogData<C: PaxosTypeConfig> {
    entries: BTreeMap<LogIndex, StoredEntry<C>>,
    state: LogState<C>,
}

impl<C: PaxosTypeConfig> GroupLogData<C> {
    fn empty() -> Self {
        Self {
            entries: BTreeMap::new(),
            state: LogState {
                promised: Ballot::zero(),
                accepted_ballot: Ballot::zero(),
                accepted_idx: 0,
                decided_idx: 0,
                first_index: 1,
                last_index: 0,
                last_config: None,
            },
        }
    }

    fn validate(&self, batch: &LogBatch<C>) -> Result<(), IoError> {
        if let Some(from) = batch.truncate_from
            && from <= self.state.decided_idx
        {
            return Err(storage_err(format!(
                "truncate_from {from} <= decided_idx {}",
                self.state.decided_idx
            )));
        }
        if let Some(d) = batch.decided_idx
            && d < self.state.decided_idx
        {
            return Err(storage_err(format!(
                "decided_idx regressed {} -> {d}",
                self.state.decided_idx
            )));
        }
        if let Some(upto) = batch.purge_upto
            && upto > self.state.decided_idx
        {
            return Err(storage_err(format!(
                "purge_upto {upto} > decided_idx {}",
                self.state.decided_idx
            )));
        }
        if let Some(first) = batch.entries.first() {
            let expect = batch.truncate_from.unwrap_or(self.state.last_index + 1);
            if first.index != expect {
                return Err(storage_err(format!(
                    "append starts at {} expected {expect}",
                    first.index
                )));
            }
        }
        if !batch
            .entries
            .windows(2)
            .all(|w| w[1].index == w[0].index + 1)
        {
            return Err(storage_err("non-contiguous entries"));
        }
        Ok(())
    }

    fn apply(&mut self, batch: LogBatch<C>) -> LogState<C> {
        if let Some(upto) = batch.purge_upto {
            self.entries.retain(|i, _| *i > upto);
            self.state.first_index = self.state.first_index.max(upto + 1);
        }
        if let Some(from) = batch.truncate_from {
            self.entries.retain(|i, _| *i < from);
            self.state.last_index = from - 1;
            self.state.accepted_idx = self.state.accepted_idx.min(from - 1);
            if let Some((cfg_idx, _)) = self.state.last_config
                && cfg_idx >= from
            {
                self.state.last_config = self.entries.values().rev().find_map(|e| match &e.entry {
                    Entry::Config(c) => Some((e.index, c.clone())),
                    _ => None,
                });
            }
        }
        for e in batch.entries {
            if let Entry::Config(c) = &e.entry {
                self.state.last_config = Some((e.index, c.clone()));
            }
            self.state.last_index = e.index;
            self.state.accepted_idx = self.state.accepted_idx.max(e.index);
            self.entries.insert(e.index, e);
        }
        if let Some(b) = batch.promised {
            self.state.promised = b;
        }
        if let Some(b) = batch.accepted_ballot {
            self.state.accepted_ballot = b;
        }
        if let Some(d) = batch.decided_idx {
            self.state.decided_idx = d;
        }
        self.state.clone()
    }
}

// ───────────────────────── 1. MemMultiLog ─────────────────────────

/// 内存多组 [`MultiLogStore`] 参照实现。
pub struct MemMultiLog<G: GroupId, C: PaxosTypeConfig> {
    groups: Arc<RwLock<HashMap<G, GroupLogData<C>>>>,
}

impl<G: GroupId, C: PaxosTypeConfig> Clone for MemMultiLog<G, C> {
    fn clone(&self) -> Self {
        Self {
            groups: Arc::clone(&self.groups),
        }
    }
}

impl<G: GroupId, C: PaxosTypeConfig> Default for MemMultiLog<G, C> {
    fn default() -> Self {
        Self::new()
    }
}

impl<G: GroupId, C: PaxosTypeConfig> MemMultiLog<G, C> {
    /// 创建空的多组内存日志。
    #[must_use]
    pub fn new() -> Self {
        Self {
            groups: Arc::new(RwLock::new(HashMap::new())),
        }
    }
}

/// 内存多组读句柄。
pub struct MemMultiReader<G: GroupId, C: PaxosTypeConfig> {
    groups: Arc<RwLock<HashMap<G, GroupLogData<C>>>>,
}

impl<G: GroupId, C: PaxosTypeConfig> Clone for MemMultiReader<G, C> {
    fn clone(&self) -> Self {
        Self {
            groups: Arc::clone(&self.groups),
        }
    }
}

impl<G: GroupId, C: PaxosTypeConfig> MultiLogReader<G, C> for MemMultiReader<G, C> {
    fn entries(
        &self,
        group: G,
        range: Range<LogIndex>,
    ) -> impl std::future::Future<Output = Result<Vec<StoredEntry<C>>, IoError>> + Send {
        let g = self.groups.read().expect("mem multi log");
        let Some(data) = g.get(&group) else {
            return std::future::ready(Ok(Vec::new()));
        };
        if range.start < data.state.first_index {
            return std::future::ready(Err(storage_err(format!(
                "group {group}: reading {} < first_index {}",
                range.start, data.state.first_index
            ))));
        }
        let mut out = Vec::new();
        for i in range {
            let Some(e) = data.entries.get(&i) else { break };
            out.push(e.clone());
        }
        std::future::ready(Ok(out))
    }
}

impl<G: GroupId, C: PaxosTypeConfig> MultiLogStore<G, C> for MemMultiLog<G, C> {
    type Reader = MemMultiReader<G, C>;

    fn state(
        &self,
        group: G,
    ) -> impl std::future::Future<Output = Result<LogState<C>, IoError>> + Send {
        let g = self.groups.read().expect("mem multi log");
        let state = g
            .get(&group)
            .map_or_else(|| GroupLogData::<C>::empty().state, |d| d.state.clone());
        std::future::ready(Ok(state))
    }

    fn reader(&self) -> Self::Reader {
        MemMultiReader {
            groups: Arc::clone(&self.groups),
        }
    }

    fn write_multi(
        &self,
        batches: Vec<(G, LogBatch<C>)>,
    ) -> impl std::future::Future<Output = Result<Vec<(G, LogState<C>)>, IoError>> + Send {
        let mut g = self.groups.write().expect("mem multi log");
        // 先校验再应用：保持每批原子性（兼容同一批内同组连续两条写）。
        let mut out = Vec::with_capacity(batches.len());
        for (group, batch) in batches {
            let data = g.entry(group).or_insert_with(GroupLogData::empty);
            if let Err(e) = data.validate(&batch) {
                return std::future::ready(Err(e));
            }
            let st = data.apply(batch);
            out.push((group, st));
        }
        std::future::ready(Ok(out))
    }

    fn remove_group(
        &self,
        group: G,
    ) -> impl std::future::Future<Output = Result<(), IoError>> + Send {
        self.groups.write().expect("mem multi log").remove(&group);
        std::future::ready(Ok(()))
    }
}

// ───────────────────────── 2. MemMultiSm ─────────────────────────

struct GroupSmData<C: PaxosTypeConfig> {
    applied: Vec<StoredEntry<C>>,
    last_applied: LogIndex,
    snapshot: Option<Snapshot<C, Vec<StoredEntry<C>>>>,
}

impl<C: PaxosTypeConfig> Default for GroupSmData<C> {
    fn default() -> Self {
        Self {
            applied: Vec::new(),
            last_applied: 0,
            snapshot: None,
        }
    }
}

/// 内存多组 [`MultiStateMachine`] 参照实现。
pub struct MemMultiSm<G: GroupId, C: PaxosTypeConfig> {
    groups: Arc<RwLock<HashMap<G, GroupSmData<C>>>>,
}

impl<G: GroupId, C: PaxosTypeConfig> Clone for MemMultiSm<G, C> {
    fn clone(&self) -> Self {
        Self {
            groups: Arc::clone(&self.groups),
        }
    }
}

impl<G: GroupId, C: PaxosTypeConfig> Default for MemMultiSm<G, C> {
    fn default() -> Self {
        Self::new()
    }
}

impl<G: GroupId, C: PaxosTypeConfig> MemMultiSm<G, C> {
    /// 创建空的多组状态机。
    #[must_use]
    pub fn new() -> Self {
        Self {
            groups: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// 读取指定组已应用的记录（测试与业务直读用）。
    #[must_use]
    pub fn applied(&self, group: G) -> Vec<StoredEntry<C>> {
        self.groups
            .read()
            .expect("mem multi sm")
            .get(&group)
            .map_or_else(Vec::new, |d| d.applied.clone())
    }

    /// 读取指定组的已应用水位。
    #[must_use]
    pub fn last_applied(&self, group: G) -> LogIndex {
        self.groups
            .read()
            .expect("mem multi sm")
            .get(&group)
            .map_or(0, |d| d.last_applied)
    }
}

impl<G, C> MultiStateMachine<G, C> for MemMultiSm<G, C>
where
    G: GroupId,
    C: PaxosTypeConfig,
    CmdOf<C>: Serialize + DeserializeOwned,
    NodeIdOf<C>: Serialize + DeserializeOwned,
    NodeOf<C>: Serialize + DeserializeOwned,
{
    type SnapshotData = Vec<StoredEntry<C>>;

    fn applied_state(
        &self,
        group: G,
    ) -> impl std::future::Future<Output = Result<AppliedState<C>, IoError>> + Send {
        let g = self.groups.read().expect("mem multi sm");
        let st = g.get(&group).map_or_else(
            || AppliedState {
                last_applied: 0,
                last_snapshot: None,
            },
            |d| AppliedState {
                last_applied: d.last_applied,
                last_snapshot: d.snapshot.as_ref().map(|s| s.meta.clone()),
            },
        );
        std::future::ready(Ok(st))
    }

    fn apply_multi(
        &self,
        items: Vec<(G, Vec<StoredEntry<C>>)>,
    ) -> impl std::future::Future<
        Output = Result<Vec<(G, Vec<(LogIndex, CmdResultOf<C>)>)>, IoError>,
    > + Send {
        let mut g = self.groups.write().expect("mem multi sm");
        let mut out = Vec::with_capacity(items.len());
        for (group, entries) in items {
            let d = g.entry(group).or_default();
            for e in entries {
                if e.index > d.last_applied {
                    d.last_applied = e.index;
                    d.applied.push(e);
                }
            }
            out.push((group, Vec::new()));
        }
        std::future::ready(Ok(out))
    }

    fn build_snapshot(
        &self,
        group: G,
    ) -> impl std::future::Future<Output = Result<Snapshot<C, Self::SnapshotData>, IoError>>
    + Send
    + 'static {
        let snap = {
            let mut g = self.groups.write().expect("mem multi sm");
            let d = g.entry(group).or_default();
            let snap = Snapshot {
                meta: SnapshotMeta {
                    last_index: d.last_applied,
                    last_ballot: Ballot::zero(),
                    snapshot_id: format!("g{group}-{}", d.last_applied),
                    config: None,
                },
                data: d.applied.clone(),
            };
            d.snapshot = Some(snap.clone());
            snap
        };
        std::future::ready(Ok(snap))
    }

    fn install_snapshot(
        &self,
        group: G,
        snapshot: Snapshot<C, Self::SnapshotData>,
    ) -> impl std::future::Future<Output = Result<(), IoError>> + Send {
        let mut g = self.groups.write().expect("mem multi sm");
        let d = g.entry(group).or_default();
        d.applied.clone_from(&snapshot.data);
        d.last_applied = d.last_applied.max(snapshot.meta.last_index);
        d.snapshot = Some(snapshot);
        std::future::ready(Ok(()))
    }

    fn current_snapshot(
        &self,
        group: G,
    ) -> impl std::future::Future<Output = Result<Option<Snapshot<C, Self::SnapshotData>>, IoError>> + Send
    {
        let out = self
            .groups
            .read()
            .expect("mem multi sm")
            .get(&group)
            .and_then(|d| d.snapshot.clone());
        std::future::ready(Ok(out))
    }

    fn remove_group(
        &self,
        group: G,
    ) -> impl std::future::Future<Output = Result<(), IoError>> + Send {
        self.groups.write().expect("mem multi sm").remove(&group);
        std::future::ready(Ok(()))
    }
}

// ───────────────────────── 4. MemMultiNet（进程内多路复用传输） ─────────────────────────

type InboundMsg<G, C> = (NodeIdOf<C>, G, Message<C>);
type NodeInbox<G, C> = mpsc::UnboundedSender<InboundMsg<G, C>>;
type InboxMap<G, C> = Arc<RwLock<HashMap<NodeIdOf<C>, NodeInbox<G, C>>>>;
type PendingMap<G, C> = Arc<Mutex<HashMap<NodeIdOf<C>, VecDeque<InboundMsg<G, C>>>>>;

/// 进程内节点级多路复用总线（所有共识组共享节点收件箱，无轮询延迟）。
pub struct MultiWire<G: GroupId, C: PaxosTypeConfig> {
    inboxes: InboxMap<G, C>,
    pending: PendingMap<G, C>,
}

impl<G: GroupId, C: PaxosTypeConfig> Clone for MultiWire<G, C> {
    fn clone(&self) -> Self {
        Self {
            inboxes: Arc::clone(&self.inboxes),
            pending: Arc::clone(&self.pending),
        }
    }
}

impl<G: GroupId, C: PaxosTypeConfig> Default for MultiWire<G, C> {
    fn default() -> Self {
        Self::new()
    }
}

impl<G: GroupId, C: PaxosTypeConfig> MultiWire<G, C> {
    /// 创建进程内多路复用网络总线。
    #[must_use]
    pub fn new() -> Self {
        Self {
            inboxes: Arc::new(RwLock::new(HashMap::new())),
            pending: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    fn deliver(
        &self,
        from: NodeIdOf<C>,
        to: NodeIdOf<C>,
        group: G,
        msg: Message<C>,
    ) -> Result<(), IoError> {
        if let Some(tx) = self.inboxes.read().expect("wire").get(&to) {
            tx.send((from, group, msg))
                .map_err(|_| transport_err(format!("node {to} closed")))
        } else {
            self.pending
                .lock()
                .expect("wire")
                .entry(to)
                .or_default()
                .push_back((from, group, msg));
            Ok(())
        }
    }
}

/// 内存多路复用 [`MultiNetwork`]。
pub struct MemMultiNet<G: GroupId, C: PaxosTypeConfig> {
    wire: MultiWire<G, C>,
    self_id: NodeIdOf<C>,
}

impl<G: GroupId, C: PaxosTypeConfig> Clone for MemMultiNet<G, C> {
    fn clone(&self) -> Self {
        Self {
            wire: self.wire.clone(),
            self_id: self.self_id,
        }
    }
}

impl<G: GroupId, C: PaxosTypeConfig> MemMultiNet<G, C> {
    /// 为节点 `self_id` 构造共享多路复用网络视图。
    #[must_use]
    pub fn new(wire: MultiWire<G, C>, self_id: NodeIdOf<C>) -> Self {
        Self { wire, self_id }
    }
}

/// 内存多路复用发送端。
pub struct MemMultiClient<G: GroupId, C: PaxosTypeConfig> {
    wire: MultiWire<G, C>,
    from: NodeIdOf<C>,
    to: NodeIdOf<C>,
}

impl<G: GroupId, C: PaxosTypeConfig> MultiNetworkClient<G, C> for MemMultiClient<G, C> {
    fn send(
        &mut self,
        group: G,
        msg: Message<C>,
    ) -> impl std::future::Future<Output = Result<(), IoError>> + Send {
        std::future::ready(self.wire.deliver(self.from, self.to, group, msg))
    }
}

/// 内存多路复用入站流。
pub struct MemMultiListener<G: GroupId, C: PaxosTypeConfig> {
    rx: mpsc::UnboundedReceiver<InboundMsg<G, C>>,
}

impl<G: GroupId, C: PaxosTypeConfig> MultiNetworkListener<G, C> for MemMultiListener<G, C> {
    async fn recv(&mut self) -> Result<InboundMsg<G, C>, IoError> {
        self.rx
            .recv()
            .await
            .ok_or_else(|| transport_err("mem multi listener closed"))
    }
}

impl<G: GroupId, C: PaxosTypeConfig> MultiNetwork<G, C> for MemMultiNet<G, C> {
    type Client = MemMultiClient<G, C>;
    type Listener = MemMultiListener<G, C>;

    fn client(
        &self,
        target: NodeIdOf<C>,
    ) -> impl std::future::Future<Output = Result<Self::Client, IoError>> + Send {
        std::future::ready(Ok(MemMultiClient {
            wire: self.wire.clone(),
            from: self.self_id,
            to: target,
        }))
    }

    fn listen(&self) -> impl std::future::Future<Output = Result<Self::Listener, IoError>> + Send {
        let (tx, rx) = mpsc::unbounded_channel();
        if let Some(q) = self
            .wire
            .pending
            .lock()
            .expect("wire")
            .remove(&self.self_id)
        {
            for item in q {
                let _ = tx.send(item);
            }
        }
        self.wire
            .inboxes
            .write()
            .expect("wire")
            .insert(self.self_id, tx);
        std::future::ready(Ok(MemMultiListener { rx }))
    }
}

// ───────────────────────── 5. TcpMultiNet（节点级单 TCP 连接多路复用） ─────────────────────────

/// 节点路由表：`NodeId -> SocketAddr`。
pub type MultiPeerTable<C> = Arc<RwLock<BTreeMap<NodeIdOf<C>, SocketAddr>>>;

async fn tcp_write_frame<W: AsyncWriteExt + Unpin>(
    w: &mut W,
    payload: &[u8],
    flush: bool,
) -> Result<(), IoError> {
    let len = u32::try_from(payload.len()).map_err(|_| transport_err("tcp frame overflow"))?;
    w.write_all(&len.to_le_bytes())
        .await
        .map_err(|e| transport_err(format!("tcp write len: {e}")))?;
    w.write_all(payload)
        .await
        .map_err(|e| transport_err(format!("tcp write body: {e}")))?;
    if flush {
        w.flush()
            .await
            .map_err(|e| transport_err(format!("tcp flush: {e}")))?;
    }
    Ok(())
}

async fn tcp_read_frame<R: AsyncReadExt + Unpin>(r: &mut R) -> Result<Vec<u8>, IoError> {
    let mut lb = [0u8; 4];
    r.read_exact(&mut lb)
        .await
        .map_err(|e| transport_err(format!("tcp read len: {e}")))?;
    let len = u32::from_le_bytes(lb);
    if len > MAX_FRAME_LEN {
        return Err(transport_err("tcp frame exceeds limit"));
    }
    let mut buf = vec![0u8; len as usize];
    r.read_exact(&mut buf)
        .await
        .map_err(|e| transport_err(format!("tcp read body: {e}")))?;
    Ok(buf)
}

const MULTI_HANDSHAKE_MAGIC: [u8; 4] = *b"OPXM";
const DEFAULT_MULTI_CLUSTER_ID: u64 = 1;

#[derive(Serialize, Deserialize)]
struct MultiTcpHandshake<Id> {
    magic: [u8; 4],
    min_version: u16,
    max_version: u16,
    cluster_id: u64,
    sender_id: Id,
    auth_mac: Option<[u8; 32]>,
}

/// 真实异步 TCP 多路复用 [`MultiNetwork`]：每对节点仅建立一条 `TCP_NODELAY` 连接承载全部共识组，
/// 使用版本化 [`WireEnvelope`] 封包、`cluster_id` 握手协商、可选 HMAC-SHA256 鉴权，并支持 `send_batch` 合帧发送。
pub struct TcpMultiNet<G: GroupId, C: PaxosTypeConfig> {
    self_id: NodeIdOf<C>,
    cluster_id: u64,
    psk: Option<Arc<[u8]>>,
    local_addr: SocketAddr,
    peers: MultiPeerTable<C>,
    listener: Arc<Mutex<Option<TcpListener>>>,
    _marker: std::marker::PhantomData<fn() -> G>,
}

impl<G: GroupId, C: PaxosTypeConfig> Clone for TcpMultiNet<G, C> {
    fn clone(&self) -> Self {
        Self {
            self_id: self.self_id,
            cluster_id: self.cluster_id,
            psk: self.psk.clone(),
            local_addr: self.local_addr,
            peers: Arc::clone(&self.peers),
            listener: Arc::clone(&self.listener),
            _marker: std::marker::PhantomData,
        }
    }
}

impl<G: GroupId, C: PaxosTypeConfig> TcpMultiNet<G, C> {
    /// 绑定本地端口（默认 `cluster_id = 1`，无鉴权）并注册到节点路由表。
    ///
    /// # Errors
    /// 绑定端口失败时返回 [`IoError::Transport`]。
    pub async fn bind(
        self_id: NodeIdOf<C>,
        addr: SocketAddr,
        peers: MultiPeerTable<C>,
    ) -> Result<Self, IoError> {
        Self::bind_authenticated(self_id, addr, peers, DEFAULT_MULTI_CLUSTER_ID, None).await
    }

    /// 绑定本地端口并指定 `cluster_id`（拒绝来自不同 `cluster_id` 或不兼容协议版本的误连）。
    ///
    /// # Errors
    /// 绑定端口失败时返回 [`IoError::Transport`]。
    pub async fn bind_in_cluster(
        self_id: NodeIdOf<C>,
        addr: SocketAddr,
        peers: MultiPeerTable<C>,
        cluster_id: u64,
    ) -> Result<Self, IoError> {
        Self::bind_authenticated(self_id, addr, peers, cluster_id, None).await
    }

    /// 绑定本地端口并启用 `cluster_id` 与可选 HMAC-SHA256 挑战-响应集群鉴权。
    ///
    /// # Errors
    /// 绑定端口失败时返回 [`IoError::Transport`]。
    pub async fn bind_authenticated(
        self_id: NodeIdOf<C>,
        addr: SocketAddr,
        peers: MultiPeerTable<C>,
        cluster_id: u64,
        psk: Option<Vec<u8>>,
    ) -> Result<Self, IoError> {
        if psk.as_ref().is_some_and(Vec::is_empty) {
            return Err(transport_err("cluster PSK must not be empty"));
        }
        let listener = TcpListener::bind(addr)
            .await
            .map_err(|e| transport_err(format!("tcp bind {addr}: {e}")))?;
        let local_addr = listener
            .local_addr()
            .map_err(|e| transport_err(format!("tcp local_addr: {e}")))?;
        peers.write().expect("peers").insert(self_id, local_addr);
        Ok(Self {
            self_id,
            cluster_id,
            psk: psk.map(Arc::from),
            local_addr,
            peers,
            listener: Arc::new(Mutex::new(Some(listener))),
            _marker: std::marker::PhantomData,
        })
    }

    /// 本地监听地址。
    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }
}

/// 真实 TCP 多路复用出站客户端。
pub struct TcpMultiClient<G: GroupId, C: PaxosTypeConfig> {
    writer: BufWriter<TcpStream>,
    _marker: std::marker::PhantomData<fn(G, Message<C>)>,
}

impl<G, C> MultiNetworkClient<G, C> for TcpMultiClient<G, C>
where
    G: GroupId + Serialize + DeserializeOwned,
    C: PaxosTypeConfig,
    CmdOf<C>: Serialize + DeserializeOwned,
    NodeIdOf<C>: Serialize + DeserializeOwned,
    NodeOf<C>: Serialize + DeserializeOwned,
{
    async fn send(&mut self, group: G, msg: Message<C>) -> Result<(), IoError> {
        let body = codec()
            .serialize(&(group, msg))
            .map_err(|e| transport_err(format!("encode multi tcp msg: {e}")))?;
        let frame = WireEnvelope::v1(body)
            .encode()
            .map_err(|e| transport_err(format!("encode multi wire envelope: {e}")))?;
        tcp_write_frame(&mut self.writer, &frame, true).await
    }

    async fn send_batch(&mut self, msgs: Vec<(G, Message<C>)>) -> Result<(), IoError> {
        for (group, msg) in msgs {
            let body = codec()
                .serialize(&(group, msg))
                .map_err(|e| transport_err(format!("encode multi tcp msg: {e}")))?;
            let frame = WireEnvelope::v1(body)
                .encode()
                .map_err(|e| transport_err(format!("encode multi wire envelope: {e}")))?;
            tcp_write_frame(&mut self.writer, &frame, false).await?;
        }
        self.writer
            .flush()
            .await
            .map_err(|e| transport_err(format!("tcp batch flush: {e}")))
    }
}

/// 真实 TCP 多路复用入站流。
pub struct TcpMultiListener<G: GroupId, C: PaxosTypeConfig> {
    rx: mpsc::Receiver<InboundMsg<G, C>>,
    accept_task: tokio::task::JoinHandle<()>,
}

impl<G: GroupId, C: PaxosTypeConfig> Drop for TcpMultiListener<G, C> {
    fn drop(&mut self) {
        self.accept_task.abort();
    }
}

impl<G: GroupId, C: PaxosTypeConfig> MultiNetworkListener<G, C> for TcpMultiListener<G, C> {
    async fn recv(&mut self) -> Result<InboundMsg<G, C>, IoError> {
        self.rx
            .recv()
            .await
            .ok_or_else(|| transport_err("tcp multi listener closed"))
    }
}

async fn serve_multi_tcp_conn<G, C>(
    mut stream: TcpStream,
    expected_cluster: u64,
    psk: Option<Arc<[u8]>>,
    tx: mpsc::Sender<InboundMsg<G, C>>,
) where
    G: GroupId + DeserializeOwned,
    C: PaxosTypeConfig,
    CmdOf<C>: DeserializeOwned,
    NodeIdOf<C>: Serialize + DeserializeOwned,
    NodeOf<C>: DeserializeOwned,
{
    let challenge_nonce = if psk.is_some() {
        let nonce = generate_nonce();
        if tokio::time::timeout(
            TCP_CONNECT_TIMEOUT,
            tcp_write_frame(&mut stream, &nonce, true),
        )
        .await
        .is_err()
        {
            return;
        }
        Some(nonce)
    } else {
        None
    };
    let Ok(Ok(hs_bytes)) =
        tokio::time::timeout(TCP_CONNECT_TIMEOUT, tcp_read_frame(&mut stream)).await
    else {
        return;
    };
    let Ok(hs) = codec().deserialize::<MultiTcpHandshake<NodeIdOf<C>>>(&hs_bytes) else {
        return;
    };
    if hs.magic != MULTI_HANDSHAKE_MAGIC
        || hs.cluster_id != expected_cluster
        || negotiate_version(
            MIN_SUPPORTED_WIRE_VERSION,
            CURRENT_WIRE_VERSION,
            hs.min_version,
            hs.max_version,
        )
        .is_none()
    {
        return;
    }
    if let (Some(key), Some(nonce)) = (psk.as_deref(), challenge_nonce.as_ref()) {
        let Some(mac) = hs.auth_mac else {
            return;
        };
        let Ok(sender_bytes) = codec().serialize(&hs.sender_id) else {
            return;
        };
        if !verify_handshake(
            key,
            &HandshakeClaims {
                magic: MULTI_HANDSHAKE_MAGIC,
                min_version: hs.min_version,
                max_version: hs.max_version,
                cluster_id: hs.cluster_id,
                sender_bytes: &sender_bytes,
                nonce,
            },
            &mac,
        ) {
            return;
        }
    } else if hs.auth_mac.is_some() {
        return;
    }
    let sender_id = hs.sender_id;
    loop {
        let Ok(frame) = tcp_read_frame(&mut stream).await else {
            break;
        };
        let Ok(body) = WireEnvelope::decode_body_slice(&frame, CURRENT_WIRE_VERSION, &[]) else {
            break;
        };
        let Ok((group, msg)) = codec().deserialize::<(G, Message<C>)>(body) else {
            break;
        };
        if tx.send((sender_id, group, msg)).await.is_err() {
            break;
        }
    }
}

impl<G, C> MultiNetwork<G, C> for TcpMultiNet<G, C>
where
    G: GroupId + Serialize + DeserializeOwned,
    C: PaxosTypeConfig,
    CmdOf<C>: Serialize + DeserializeOwned,
    NodeIdOf<C>: Serialize + DeserializeOwned,
    NodeOf<C>: Serialize + DeserializeOwned,
{
    type Client = TcpMultiClient<G, C>;
    type Listener = TcpMultiListener<G, C>;

    async fn client(&self, target: NodeIdOf<C>) -> Result<Self::Client, IoError> {
        let addr = self
            .peers
            .read()
            .expect("peers")
            .get(&target)
            .copied()
            .ok_or_else(|| transport_err(format!("unknown peer {target}")))?;
        let mut stream = tokio::time::timeout(TCP_CONNECT_TIMEOUT, TcpStream::connect(addr))
            .await
            .map_err(|_| transport_err(format!("connect {target} timed out")))?
            .map_err(|e| transport_err(format!("connect {target}: {e}")))?;
        let _ = stream.set_nodelay(true);
        let auth_mac = if let Some(ref psk) = self.psk {
            let challenge = tokio::time::timeout(TCP_CONNECT_TIMEOUT, tcp_read_frame(&mut stream))
                .await
                .map_err(|_| transport_err("multi auth challenge timed out"))??;
            let nonce: [u8; 32] = challenge
                .try_into()
                .map_err(|_| transport_err("invalid multi auth challenge length"))?;
            let sender_bytes = codec()
                .serialize(&self.self_id)
                .map_err(|e| transport_err(format!("encode sender_id: {e}")))?;
            Some(sign_handshake(
                psk,
                &HandshakeClaims {
                    magic: MULTI_HANDSHAKE_MAGIC,
                    min_version: MIN_SUPPORTED_WIRE_VERSION,
                    max_version: CURRENT_WIRE_VERSION,
                    cluster_id: self.cluster_id,
                    sender_bytes: &sender_bytes,
                    nonce: &nonce,
                },
            ))
        } else {
            None
        };
        let mut writer = BufWriter::new(stream);
        let hs = codec()
            .serialize(&MultiTcpHandshake {
                magic: MULTI_HANDSHAKE_MAGIC,
                min_version: MIN_SUPPORTED_WIRE_VERSION,
                max_version: CURRENT_WIRE_VERSION,
                cluster_id: self.cluster_id,
                sender_id: self.self_id,
                auth_mac,
            })
            .map_err(|e| transport_err(format!("encode hs: {e}")))?;
        tcp_write_frame(&mut writer, &hs, true).await?;
        Ok(TcpMultiClient {
            writer,
            _marker: std::marker::PhantomData,
        })
    }

    async fn listen(&self) -> Result<Self::Listener, IoError> {
        let pre = self.listener.lock().expect("listener").take();
        let listener = match pre {
            Some(l) => l,
            None => TcpListener::bind(self.local_addr)
                .await
                .map_err(|e| transport_err(format!("tcp rebind: {e}")))?,
        };
        let (tx, rx) = mpsc::channel(8192);
        let expected_cluster = self.cluster_id;
        let expected_psk = self.psk.clone();
        let accept_task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let _ = stream.set_nodelay(true);
                tokio::spawn(serve_multi_tcp_conn(
                    stream,
                    expected_cluster,
                    expected_psk.clone(),
                    tx.clone(),
                ));
            }
        });
        Ok(TcpMultiListener { rx, accept_task })
    }
}
