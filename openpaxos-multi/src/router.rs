//! 节点级共享多路复用网络路由器：每目标节点唯一连接与批量合帧发送。

use crate::metrics::HostMetrics;
use crate::traits::{GroupId, MultiNetwork, MultiNetworkClient};
use openpaxos_types::{Message, NodeIdOf, PaxosTypeConfig};
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::sync::{mpsc, watch};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const SEND_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_WIRE_BATCH: usize = 128;

type PeerSender<G, C> = mpsc::Sender<(G, Message<C>)>;
type PeerMap<G, C> = RwLock<HashMap<NodeIdOf<C>, PeerSender<G, C>>>;

/// 全节点所有分片共享的出站路由器。
pub(crate) struct PeerRouter<G, C, N>
where
    G: GroupId,
    C: PaxosTypeConfig,
    N: MultiNetwork<G, C>,
{
    net: Arc<N>,
    peers: PeerMap<G, C>,
    peer_cap: usize,
    shutdown: watch::Receiver<bool>,
    metrics: Arc<HostMetrics>,
}

impl<G, C, N> PeerRouter<G, C, N>
where
    G: GroupId,
    C: PaxosTypeConfig,
    N: MultiNetwork<G, C>,
{
    pub(crate) fn new(
        net: Arc<N>,
        peer_cap: usize,
        shutdown: watch::Receiver<bool>,
        metrics: Arc<HostMetrics>,
    ) -> Self {
        Self {
            net,
            peers: RwLock::new(HashMap::new()),
            peer_cap,
            shutdown,
            metrics,
        }
    }

    /// 取得（或按需创建）发往 `target` 的共享发送通道。
    pub(crate) fn sender_for(&self, target: NodeIdOf<C>) -> mpsc::Sender<(G, Message<C>)> {
        if let Some(tx) = self.peers.read().expect("peer router").get(&target) {
            return tx.clone();
        }
        let mut guard = self.peers.write().expect("peer router");
        if let Some(tx) = guard.get(&target) {
            return tx.clone();
        }
        let (tx, rx) = mpsc::channel(self.peer_cap);
        spawn_multi_peer_worker(
            Arc::clone(&self.net),
            target,
            rx,
            self.shutdown.clone(),
            Arc::clone(&self.metrics),
        );
        guard.insert(target, tx.clone());
        tx
    }

    /// 非阻塞入队发往 `target` 的多路复用消息（队列满时按 T1 at-most-once 语义丢弃）。
    pub(crate) fn send(&self, target: NodeIdOf<C>, group: G, msg: Message<C>) {
        let tx = self.sender_for(target);
        let _ = tx.try_send((group, msg));
    }
}

fn spawn_multi_peer_worker<G, C, N>(
    net: Arc<N>,
    target: NodeIdOf<C>,
    mut rx: mpsc::Receiver<(G, Message<C>)>,
    mut shutdown: watch::Receiver<bool>,
    metrics: Arc<HostMetrics>,
) where
    G: GroupId,
    C: PaxosTypeConfig,
    N: MultiNetwork<G, C>,
{
    tokio::spawn(async move {
        let mut client: Option<N::Client> = None;
        let mut backoff = Duration::from_millis(10);
        let mut batch = Vec::with_capacity(MAX_WIRE_BATCH);

        loop {
            batch.clear();
            let first = tokio::select! {
                biased;
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                    continue;
                }
                item = rx.recv() => match item {
                    Some(x) => x,
                    None => break,
                }
            };
            batch.push(first);
            while batch.len() < MAX_WIRE_BATCH {
                match rx.try_recv() {
                    Ok(item) => batch.push(item),
                    Err(_) => break,
                }
            }

            if client.is_none() {
                if let Ok(Ok(c)) = tokio::time::timeout(CONNECT_TIMEOUT, net.client(target)).await {
                    client = Some(c);
                    backoff = Duration::from_millis(10);
                } else {
                    tokio::select! {
                        () = tokio::time::sleep(backoff) => {}
                        _ = shutdown.changed() => {
                            if *shutdown.borrow() {
                                break;
                            }
                        }
                    }
                    backoff = (backoff * 2).min(Duration::from_secs(1));
                    continue;
                }
            }

            let count = batch.len() as u64;
            if let Some(c) = client.as_mut() {
                let to_send = std::mem::take(&mut batch);
                match tokio::time::timeout(SEND_TIMEOUT, c.send_batch(to_send)).await {
                    Ok(Ok(())) => {
                        metrics.messages_sent.fetch_add(count, Ordering::Relaxed);
                    }
                    _ => {
                        client = None;
                    }
                }
            }
        }
    });
}
