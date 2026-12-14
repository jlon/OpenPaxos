//! 基于真实异步 TCP (`tokio::net`) 的 [`Network`] 参照实现。
//!
//! # 线协议
//!
//! 1. 每条出站连接建连后立刻发送一次握手帧：`[u32 LE 长度][bincode(sender_id)]`。
//! 2. 随后每条协议消息编码为：`[u32 LE 长度][bincode(Message<C>)]`（上限 64 MiB）。
//! 3. 所有连接启用 `TCP_NODELAY`，消除 Nagle + Delayed ACK 带来的 40ms 尾延迟。
//! 4. 每对 `(src, dst)` 独占独立 TCP 连接，天然满足单链路保序（T1）与跨链路无队头阻塞。

#![deny(missing_docs)]

use bincode::Options as _;
use openpaxos::prelude::auth::{HandshakeClaims, generate_nonce, sign_handshake, verify_handshake};
use openpaxos::prelude::wire::{
    CURRENT_WIRE_VERSION, MIN_SUPPORTED_WIRE_VERSION, WireEnvelope, negotiate_version,
};
use openpaxos::prelude::*;
use serde::{Serialize, de::DeserializeOwned};
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufWriter};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;

const MAX_FRAME_BYTES: u32 = 64 * 1024 * 1024;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
const INBOUND_CHANNEL_CAP: usize = 4096;
const HANDSHAKE_MAGIC: [u8; 4] = *b"OPXT";
const DEFAULT_CLUSTER_ID: u64 = 1;

#[derive(serde::Serialize, serde::Deserialize)]
struct TcpHandshake<Id> {
    magic: [u8; 4],
    min_version: u16,
    max_version: u16,
    cluster_id: u64,
    sender_id: Id,
    auth_mac: Option<[u8; 32]>,
}

fn transport_err(msg: impl std::fmt::Display) -> IoError {
    IoError::Transport(msg.to_string().into())
}

fn codec() -> impl bincode::Options {
    bincode::DefaultOptions::new().with_limit(u64::from(MAX_FRAME_BYTES))
}

async fn write_frame<W: AsyncWriteExt + Unpin>(
    writer: &mut W,
    payload: &[u8],
) -> Result<(), IoError> {
    let len =
        u32::try_from(payload.len()).map_err(|_| transport_err("tcp frame exceeds u32 length"))?;
    if len > MAX_FRAME_BYTES {
        return Err(transport_err(format!(
            "tcp frame length {len} exceeds limit {MAX_FRAME_BYTES}"
        )));
    }
    writer
        .write_all(&len.to_le_bytes())
        .await
        .map_err(|e| transport_err(format!("tcp write len failed: {e}")))?;
    writer
        .write_all(payload)
        .await
        .map_err(|e| transport_err(format!("tcp write payload failed: {e}")))?;
    writer
        .flush()
        .await
        .map_err(|e| transport_err(format!("tcp flush failed: {e}")))
}

async fn read_frame<R: AsyncReadExt + Unpin>(reader: &mut R) -> Result<Vec<u8>, IoError> {
    let mut len_buf = [0u8; 4];
    reader
        .read_exact(&mut len_buf)
        .await
        .map_err(|e| transport_err(format!("tcp read len failed: {e}")))?;
    let len = u32::from_le_bytes(len_buf);
    if len > MAX_FRAME_BYTES {
        return Err(transport_err(format!(
            "incoming tcp frame {len} exceeds limit {MAX_FRAME_BYTES}"
        )));
    }
    let mut buf = vec![0u8; len as usize];
    reader
        .read_exact(&mut buf)
        .await
        .map_err(|e| transport_err(format!("tcp read payload failed: {e}")))?;
    Ok(buf)
}

/// 可动态更新的节点路由表：`NodeId -> SocketAddr`。
pub type PeerTable<C> = Arc<RwLock<BTreeMap<NodeIdOf<C>, SocketAddr>>>;

/// 异步 TCP [`Network`] 实现（含版本协商、`cluster_id` 防跨集群误连与可选 HMAC-SHA256 挑战-响应鉴权）。
pub struct TcpNet<C: PaxosTypeConfig> {
    self_id: NodeIdOf<C>,
    cluster_id: u64,
    psk: Option<Arc<[u8]>>,
    local_addr: SocketAddr,
    peers: PeerTable<C>,
    listener: Arc<Mutex<Option<TcpListener>>>,
}

impl<C: PaxosTypeConfig> Clone for TcpNet<C> {
    fn clone(&self) -> Self {
        Self {
            self_id: self.self_id,
            cluster_id: self.cluster_id,
            psk: self.psk.clone(),
            local_addr: self.local_addr,
            peers: Arc::clone(&self.peers),
            listener: Arc::clone(&self.listener),
        }
    }
}

impl<C: PaxosTypeConfig> TcpNet<C> {
    /// 绑定本地监听地址（默认 `cluster_id = 1`，无鉴权）并注册到共享路由表。
    ///
    /// # Errors
    /// 本地端口绑定失败时返回 [`IoError::Transport`]。
    pub async fn bind(
        self_id: NodeIdOf<C>,
        addr: SocketAddr,
        peers: PeerTable<C>,
    ) -> Result<Self, IoError> {
        Self::bind_authenticated(self_id, addr, peers, DEFAULT_CLUSTER_ID, None).await
    }

    /// 绑定本地监听地址并指定 `cluster_id`（拒绝来自不同 `cluster_id` 的跨集群误连）。
    ///
    /// # Errors
    /// 本地端口绑定失败时返回 [`IoError::Transport`]。
    pub async fn bind_in_cluster(
        self_id: NodeIdOf<C>,
        addr: SocketAddr,
        peers: PeerTable<C>,
        cluster_id: u64,
    ) -> Result<Self, IoError> {
        Self::bind_authenticated(self_id, addr, peers, cluster_id, None).await
    }

    /// 绑定本地监听地址，指定 `cluster_id` 与可选集群共享密钥（HMAC-SHA256 挑战-响应双向防重放鉴权）。
    ///
    /// # Errors
    /// 本地端口绑定失败时返回 [`IoError::Transport`]。
    pub async fn bind_authenticated(
        self_id: NodeIdOf<C>,
        addr: SocketAddr,
        peers: PeerTable<C>,
        cluster_id: u64,
        psk: Option<Vec<u8>>,
    ) -> Result<Self, IoError> {
        if psk.as_ref().is_some_and(Vec::is_empty) {
            return Err(transport_err("cluster PSK must not be empty"));
        }
        let listener = TcpListener::bind(addr)
            .await
            .map_err(|e| transport_err(format!("tcp bind {addr} failed: {e}")))?;
        let local_addr = listener
            .local_addr()
            .map_err(|e| transport_err(format!("tcp local_addr failed: {e}")))?;
        peers
            .write()
            .expect("peer table")
            .insert(self_id, local_addr);
        Ok(Self {
            self_id,
            cluster_id,
            psk: psk.map(Arc::from),
            local_addr,
            peers,
            listener: Arc::new(Mutex::new(Some(listener))),
        })
    }

    /// 实际绑定的本地监听地址。
    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }
}

/// 到单个 peer 的有序 TCP 发送端。
pub struct TcpClient<C: PaxosTypeConfig> {
    writer: BufWriter<TcpStream>,
    _marker: std::marker::PhantomData<fn(Message<C>)>,
}

impl<C> NetworkClient<C> for TcpClient<C>
where
    C: PaxosTypeConfig,
    CmdOf<C>: Serialize + DeserializeOwned,
    NodeIdOf<C>: Serialize + DeserializeOwned,
    NodeOf<C>: Serialize + DeserializeOwned,
{
    async fn send(&mut self, msg: Message<C>) -> Result<(), IoError> {
        let body = codec()
            .serialize(&msg)
            .map_err(|e| transport_err(format!("serialize message failed: {e}")))?;
        let payload = WireEnvelope::v1(body)
            .encode()
            .map_err(|e| transport_err(format!("encode wire envelope failed: {e}")))?;
        write_frame(&mut self.writer, &payload).await
    }
}

/// 汇聚所有入站 TCP 连接的消息监听器。
pub struct TcpInbound<C: PaxosTypeConfig> {
    rx: mpsc::Receiver<(NodeIdOf<C>, Message<C>)>,
    accept_task: tokio::task::JoinHandle<()>,
}

impl<C: PaxosTypeConfig> Drop for TcpInbound<C> {
    fn drop(&mut self) {
        self.accept_task.abort();
    }
}

impl<C: PaxosTypeConfig> NetworkListener<C> for TcpInbound<C> {
    async fn recv(&mut self) -> Result<(NodeIdOf<C>, Message<C>), IoError> {
        self.rx
            .recv()
            .await
            .ok_or_else(|| transport_err("tcp inbound listener closed"))
    }
}

impl<C> Network<C> for TcpNet<C>
where
    C: PaxosTypeConfig,
    CmdOf<C>: Serialize + DeserializeOwned,
    NodeIdOf<C>: Serialize + DeserializeOwned,
    NodeOf<C>: Serialize + DeserializeOwned,
{
    type Client = TcpClient<C>;
    type Listener = TcpInbound<C>;

    async fn client(&self, target: NodeIdOf<C>) -> Result<Self::Client, IoError> {
        let addr = self
            .peers
            .read()
            .expect("peer table")
            .get(&target)
            .copied()
            .ok_or_else(|| transport_err(format!("unknown peer {target}")))?;

        let mut stream = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(addr))
            .await
            .map_err(|_| transport_err(format!("connect to {target} ({addr}) timed out")))?
            .map_err(|e| transport_err(format!("connect to {target} ({addr}) failed: {e}")))?;
        let _ = stream.set_nodelay(true);

        let auth_mac = if let Some(ref psk) = self.psk {
            let challenge = tokio::time::timeout(CONNECT_TIMEOUT, read_frame(&mut stream))
                .await
                .map_err(|_| transport_err("auth challenge timed out"))??;
            let nonce: [u8; 32] = challenge
                .try_into()
                .map_err(|_| transport_err("invalid auth challenge length"))?;
            let sender_bytes = codec()
                .serialize(&self.self_id)
                .map_err(|e| transport_err(format!("encode sender_id: {e}")))?;
            Some(sign_handshake(
                psk,
                &HandshakeClaims {
                    magic: HANDSHAKE_MAGIC,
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
        let handshake = codec()
            .serialize(&TcpHandshake {
                magic: HANDSHAKE_MAGIC,
                min_version: MIN_SUPPORTED_WIRE_VERSION,
                max_version: CURRENT_WIRE_VERSION,
                cluster_id: self.cluster_id,
                sender_id: self.self_id,
                auth_mac,
            })
            .map_err(|e| transport_err(format!("serialize handshake failed: {e}")))?;
        write_frame(&mut writer, &handshake).await?;

        Ok(TcpClient {
            writer,
            _marker: std::marker::PhantomData,
        })
    }

    async fn listen(&self) -> Result<Self::Listener, IoError> {
        let prebound = self.listener.lock().expect("listener lock").take();
        let listener = match prebound {
            Some(l) => l,
            None => TcpListener::bind(self.local_addr).await.map_err(|e| {
                transport_err(format!("tcp rebind {} failed: {e}", self.local_addr))
            })?,
        };
        let (tx, rx) = mpsc::channel(INBOUND_CHANNEL_CAP);
        let expected_cluster = self.cluster_id;
        let expected_psk = self.psk.clone();
        let accept_task = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let _ = stream.set_nodelay(true);
                let tx = tx.clone();
                let psk = expected_psk.clone();
                tokio::spawn(async move {
                    let challenge_nonce = if psk.is_some() {
                        let nonce = generate_nonce();
                        if tokio::time::timeout(CONNECT_TIMEOUT, write_frame(&mut stream, &nonce))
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
                        tokio::time::timeout(CONNECT_TIMEOUT, read_frame(&mut stream)).await
                    else {
                        return;
                    };
                    let Ok(hs) = codec().deserialize::<TcpHandshake<NodeIdOf<C>>>(&hs_bytes) else {
                        return;
                    };
                    if hs.magic != HANDSHAKE_MAGIC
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
                                magic: HANDSHAKE_MAGIC,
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
                        let Ok(frame) = read_frame(&mut stream).await else {
                            break;
                        };
                        let Ok(body) =
                            WireEnvelope::decode_body_slice(&frame, CURRENT_WIRE_VERSION, &[])
                        else {
                            break;
                        };
                        let Ok(msg) = codec().deserialize::<Message<C>>(body) else {
                            break;
                        };
                        if tx.send((sender_id, msg)).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        Ok(TcpInbound { rx, accept_task })
    }
}
