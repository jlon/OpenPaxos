//! WAL 二进制帧编解码与 IEEE CRC32 校验（零外部依赖、零 `unsafe`）。
//!
//! # 帧布局（单批原子帧）
//!
//! ```text
//! [MAGIC "OPXW": 4B][payload_len: u32 LE][crc32(payload): u32 LE]
//! payload:
//!   [meta_len: u32 LE][bincode(BatchMeta)]
//!   repeated entry_count times:
//!     [entry_index: u64 LE][entry_len: u32 LE][bincode(Entry<C>)]  <-- 直接记录该精确偏移供 pread 零冗余冷读
//! ```

use bincode::Options as _;
use openpaxos_types::{
    Ballot, ClusterConfig, CmdOf, Entry, IoError, LogBatch, LogIndex, LogState, NodeIdOf, NodeOf,
    PaxosTypeConfig,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

pub(crate) const WAL_MAGIC: [u8; 4] = *b"OPXW";
pub(crate) const META_MAGIC: [u8; 4] = *b"OPXM";
/// WAL 磁盘格式主版本号（受每帧 CRC32 保护，不兼容高版本启动时明确报错）。
pub(crate) const WAL_FORMAT_VERSION: u16 = 1;
pub(crate) const HEADER_LEN: usize = 12;
pub(crate) const MAX_FRAME_LEN: u32 = 128 * 1024 * 1024;

const CRC32_TABLE: [u32; 256] = {
    let mut table = [0u32; 256];
    let mut i = 0u32;
    while i < 256 {
        let mut c = i;
        let mut j = 0;
        while j < 8 {
            if c & 1 != 0 {
                c = 0xEDB8_8320 ^ (c >> 1);
            } else {
                c >>= 1;
            }
            j += 1;
        }
        table[i as usize] = c;
        i += 1;
    }
    table
};

pub(crate) fn crc32_update(mut state: u32, bytes: &[u8]) -> u32 {
    for &b in bytes {
        state = CRC32_TABLE[((state ^ u32::from(b)) & 0xFF) as usize] ^ (state >> 8);
    }
    state
}

pub(crate) fn crc32(bytes: &[u8]) -> u32 {
    !crc32_update(0xFFFF_FFFFu32, bytes)
}

pub(crate) fn storage_err(msg: impl std::fmt::Display) -> IoError {
    IoError::Storage(msg.to_string().into())
}

pub(crate) fn bincode_opts() -> impl bincode::Options {
    bincode::DefaultOptions::new().with_limit(u64::from(MAX_FRAME_LEN))
}

#[derive(Serialize, Deserialize)]
#[serde(bound(
    serialize = "NodeIdOf<C>: Serialize",
    deserialize = "NodeIdOf<C>: DeserializeOwned",
))]
pub(crate) struct BatchMeta<C: PaxosTypeConfig> {
    pub(crate) truncate_from: Option<LogIndex>,
    pub(crate) purge_upto: Option<LogIndex>,
    pub(crate) promised: Option<Ballot<NodeIdOf<C>>>,
    pub(crate) accepted_ballot: Option<Ballot<NodeIdOf<C>>>,
    pub(crate) decided_idx: Option<LogIndex>,
    pub(crate) entry_count: u32,
}

#[derive(Serialize, Deserialize)]
#[serde(bound(
    serialize = "NodeIdOf<C>: Serialize, NodeOf<C>: Serialize",
    deserialize = "NodeIdOf<C>: DeserializeOwned, NodeOf<C>: DeserializeOwned",
))]
pub(crate) struct MetaSnapshot<C: PaxosTypeConfig> {
    pub(crate) promised: Ballot<NodeIdOf<C>>,
    pub(crate) accepted_ballot: Ballot<NodeIdOf<C>>,
    pub(crate) accepted_idx: LogIndex,
    pub(crate) decided_idx: LogIndex,
    pub(crate) first_index: LogIndex,
    pub(crate) last_index: LogIndex,
    pub(crate) last_config: Option<(LogIndex, ClusterConfig<C>)>,
}

impl<C: PaxosTypeConfig> MetaSnapshot<C> {
    pub(crate) fn from_state(st: &LogState<C>) -> Self {
        Self {
            promised: st.promised,
            accepted_ballot: st.accepted_ballot,
            accepted_idx: st.accepted_idx,
            decided_idx: st.decided_idx,
            first_index: st.first_index,
            last_index: st.last_index,
            last_config: st.last_config.clone(),
        }
    }

    pub(crate) fn into_state(self) -> LogState<C> {
        LogState {
            promised: self.promised,
            accepted_ballot: self.accepted_ballot,
            accepted_idx: self.accepted_idx,
            decided_idx: self.decided_idx,
            first_index: self.first_index,
            last_index: self.last_index,
            last_config: self.last_config,
        }
    }
}

/// 单条记录在段文件内的精确字节位置（无 payload 常驻内存）。
#[derive(Debug, Clone, Copy)]
pub(crate) struct EntrySpan {
    pub(crate) index: LogIndex,
    pub(crate) offset: u64,
    pub(crate) len: u32,
}

pub(crate) type IndexedSpan<C> = (EntrySpan, Option<ClusterConfig<C>>);

/// 将整批 `LogBatch` 编码为单帧，同时返回每条 `Entry` 落盘后的精确段内字节偏移与长度。
pub(crate) fn encode_batch_frame<C>(
    batch: &LogBatch<C>,
    frame_file_offset: u64,
) -> Result<(Vec<u8>, Vec<IndexedSpan<C>>), IoError>
where
    C: PaxosTypeConfig,
    CmdOf<C>: Serialize,
    NodeIdOf<C>: Serialize,
    NodeOf<C>: Serialize,
{
    let entry_count = u32::try_from(batch.entries.len())
        .map_err(|_| storage_err("batch entry count exceeds u32"))?;
    let meta = BatchMeta::<C> {
        truncate_from: batch.truncate_from,
        purge_upto: batch.purge_upto,
        promised: batch.promised,
        accepted_ballot: batch.accepted_ballot,
        decided_idx: batch.decided_idx,
        entry_count,
    };
    let meta_bytes = bincode_opts()
        .serialize(&meta)
        .map_err(|e| storage_err(format!("encode wal batch meta: {e}")))?;
    let meta_len =
        u32::try_from(meta_bytes.len()).map_err(|_| storage_err("wal batch meta exceeds u32"))?;

    let mut payload = Vec::with_capacity(6 + meta_bytes.len() + batch.entries.len() * 32);
    payload.extend_from_slice(&WAL_FORMAT_VERSION.to_le_bytes());
    payload.extend_from_slice(&meta_len.to_le_bytes());
    payload.extend_from_slice(&meta_bytes);

    let mut spans = Vec::with_capacity(batch.entries.len());
    for stored in &batch.entries {
        let entry_bytes = bincode_opts()
            .serialize(&stored.entry)
            .map_err(|e| storage_err(format!("encode wal entry {}: {e}", stored.index)))?;
        let entry_len = u32::try_from(entry_bytes.len())
            .map_err(|_| storage_err("wal entry exceeds u32 length"))?;
        payload.extend_from_slice(&stored.index.to_le_bytes());
        payload.extend_from_slice(&entry_len.to_le_bytes());
        let entry_offset = frame_file_offset + HEADER_LEN as u64 + payload.len() as u64;
        payload.extend_from_slice(&entry_bytes);
        let cfg = match &stored.entry {
            Entry::Config(c) => Some(c.clone()),
            _ => None,
        };
        spans.push((
            EntrySpan {
                index: stored.index,
                offset: entry_offset,
                len: entry_len,
            },
            cfg,
        ));
    }

    let payload_len =
        u32::try_from(payload.len()).map_err(|_| storage_err("wal frame exceeds u32 length"))?;
    if payload_len > MAX_FRAME_LEN {
        return Err(storage_err(format!(
            "wal frame length {payload_len} exceeds max {MAX_FRAME_LEN}"
        )));
    }
    let checksum = crc32(&payload);
    let mut frame = Vec::with_capacity(HEADER_LEN + payload.len());
    frame.extend_from_slice(&WAL_MAGIC);
    frame.extend_from_slice(&payload_len.to_le_bytes());
    frame.extend_from_slice(&checksum.to_le_bytes());
    frame.extend_from_slice(&payload);
    Ok((frame, spans))
}

/// 解析重放帧：还原批元数据与每条记录的精确磁盘偏移，不在内存保留非 Config payload。
pub(crate) fn decode_batch_frame<C>(
    payload: &[u8],
    payload_file_offset: u64,
) -> Result<(BatchMeta<C>, Vec<IndexedSpan<C>>), IoError>
where
    C: PaxosTypeConfig,
    CmdOf<C>: DeserializeOwned,
    NodeIdOf<C>: DeserializeOwned,
    NodeOf<C>: DeserializeOwned,
{
    if payload.len() < 6 {
        return Err(storage_err("wal payload truncated before version/meta_len"));
    }
    let version = u16::from_le_bytes([payload[0], payload[1]]);
    if version != WAL_FORMAT_VERSION {
        return Err(storage_err(format!(
            "unsupported wal frame format version {version} (supported: {WAL_FORMAT_VERSION})"
        )));
    }
    let meta_len = u32::from_le_bytes(payload[2..6].try_into().unwrap()) as usize;
    let mut pos = 6;
    if pos + meta_len > payload.len() {
        return Err(storage_err("wal payload truncated inside batch meta"));
    }
    let meta: BatchMeta<C> = bincode_opts()
        .deserialize(&payload[pos..pos + meta_len])
        .map_err(|e| storage_err(format!("decode wal batch meta: {e}")))?;
    pos += meta_len;

    let mut spans = Vec::with_capacity(meta.entry_count as usize);
    for _ in 0..meta.entry_count {
        if pos + 12 > payload.len() {
            return Err(storage_err("wal payload truncated inside entry header"));
        }
        let index = u64::from_le_bytes(payload[pos..pos + 8].try_into().unwrap());
        let entry_len = u32::from_le_bytes(payload[pos + 8..pos + 12].try_into().unwrap());
        pos += 12;
        let end = pos + entry_len as usize;
        if end > payload.len() {
            return Err(storage_err("wal payload truncated inside entry body"));
        }
        let entry: Entry<C> = decode_entry(&payload[pos..end])?;
        let cfg = match entry {
            Entry::Config(c) => Some(c),
            _ => None,
        };
        spans.push((
            EntrySpan {
                index,
                offset: payload_file_offset + pos as u64,
                len: entry_len,
            },
            cfg,
        ));
        pos = end;
    }
    if pos != payload.len() {
        return Err(storage_err("wal payload has trailing unexpected bytes"));
    }
    Ok((meta, spans))
}

pub(crate) fn decode_entry<C>(bytes: &[u8]) -> Result<Entry<C>, IoError>
where
    C: PaxosTypeConfig,
    CmdOf<C>: DeserializeOwned,
    NodeIdOf<C>: DeserializeOwned,
    NodeOf<C>: DeserializeOwned,
{
    bincode_opts()
        .deserialize(bytes)
        .map_err(|e| storage_err(format!("decode wal entry: {e}")))
}

pub(crate) fn encode_meta_frame<C>(meta: &MetaSnapshot<C>) -> Result<Vec<u8>, IoError>
where
    C: PaxosTypeConfig,
    NodeIdOf<C>: Serialize,
    NodeOf<C>: Serialize,
{
    let body = bincode_opts()
        .serialize(meta)
        .map_err(|e| storage_err(format!("encode wal meta snapshot: {e}")))?;
    let mut payload = Vec::with_capacity(2 + body.len());
    payload.extend_from_slice(&WAL_FORMAT_VERSION.to_le_bytes());
    payload.extend_from_slice(&body);
    let len = u32::try_from(payload.len()).map_err(|_| storage_err("meta snapshot exceeds u32"))?;
    let checksum = crc32(&payload);
    let mut out = Vec::with_capacity(HEADER_LEN + payload.len());
    out.extend_from_slice(&META_MAGIC);
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&checksum.to_le_bytes());
    out.extend_from_slice(&payload);
    Ok(out)
}

pub(crate) fn decode_meta_frame<C>(bytes: &[u8]) -> Result<MetaSnapshot<C>, IoError>
where
    C: PaxosTypeConfig,
    NodeIdOf<C>: DeserializeOwned,
    NodeOf<C>: DeserializeOwned,
{
    if bytes.len() < HEADER_LEN || bytes[0..4] != META_MAGIC {
        return Err(storage_err("corrupted wal meta.bin header"));
    }
    let len = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
    let expected_crc = u32::from_le_bytes(bytes[8..12].try_into().unwrap());
    if HEADER_LEN + len != bytes.len() {
        return Err(storage_err("corrupted wal meta.bin length"));
    }
    let payload = &bytes[HEADER_LEN..];
    if crc32(payload) != expected_crc {
        return Err(storage_err("corrupted wal meta.bin crc32"));
    }
    if payload.len() < 2 {
        return Err(storage_err("corrupted wal meta.bin version"));
    }
    let version = u16::from_le_bytes([payload[0], payload[1]]);
    if version != WAL_FORMAT_VERSION {
        return Err(storage_err(format!(
            "unsupported wal meta.bin format version {version} (supported: {WAL_FORMAT_VERSION})"
        )));
    }
    bincode_opts()
        .deserialize(&payload[2..])
        .map_err(|e| storage_err(format!("decode wal meta.bin: {e}")))
}
