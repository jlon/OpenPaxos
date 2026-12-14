//! 分段跨组磁盘 WAL（低内存稀疏偏移索引 + 无锁并发 `pread` + O(1) 跨组段回收）。
//!
//! # 架构特性
//!
//! 1. **跨组单次 `fsync`**：`write_multi` 将来自任意数量分片与共识组的批写编码为单个原子 CRC32 帧，
//!    顺序追加到活跃段 `segment-NNNNNNNN.wal` 并执行单次 `sync_all()`；
//! 2. **零 payload 常驻内存**：内存索引仅保留 `(GroupId -> BTreeMap<LogIndex, EntryLoc>)`（每条 24B），
//!    冷读通过 `spawn_blocking` + 无锁 `pread` 直读段文件；
//! 3. **O(1) 跨组段回收**：当某已封口旧段内记录的每个组都已被 `purge_upto` 越过或已被 `remove_group`
//!    清理时，先原子持久化 `meta.bin`（CRC32 + `sync_all` + `rename`），随后直接 `unlink` 整段文件；
//! 4. **崩溃安全**：重启时先加载 `meta.bin` 再按段号重放所有有效帧，仅截断最后一个活跃段末尾的撕裂帧，
//!    历史段或文件中部损坏一律强报错拒绝启动。

use crate::traits::{GroupId, MultiLogReader, MultiLogStore};
use bincode::Options as _;
use openpaxos_types::{
    Ballot, ClusterConfig, CmdOf, Entry, IoError, LogBatch, LogIndex, LogState, NodeIdOf, NodeOf,
    PaxosTypeConfig, StoredEntry,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};

const WAL_MAGIC: [u8; 4] = *b"OPXM";
const META_MAGIC: [u8; 4] = *b"OPXN";
const MULTI_WAL_FORMAT_VERSION: u16 = 1;
const HEADER_LEN: usize = 12;
const MAX_FRAME_LEN: u32 = 128 * 1024 * 1024;
const SEG_PREFIX: &str = "segment-";
const SEG_SUFFIX: &str = ".wal";
const META_FILE: &str = "meta.bin";
const META_TMP_FILE: &str = "meta.bin.tmp";
const TAG_WRITE_MULTI: u8 = 1;
const TAG_REMOVE_GROUP: u8 = 2;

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

fn crc32(bytes: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &b in bytes {
        crc = CRC32_TABLE[((crc ^ u32::from(b)) & 0xFF) as usize] ^ (crc >> 8);
    }
    !crc
}

fn storage_err(msg: impl std::fmt::Display) -> IoError {
    IoError::Storage(msg.to_string().into())
}

fn codec() -> impl bincode::Options {
    bincode::DefaultOptions::new().with_limit(u64::from(MAX_FRAME_LEN))
}

/// 分段跨组 WAL 配置选项。
#[derive(Debug, Clone, Copy)]
pub struct WalMultiOptions {
    /// 每次 `write_multi` 后是否执行 `File::sync_all()`（默认 `true`）。
    pub sync_on_write: bool,
    /// 单个段文件的滚动字节阈值（默认 64 MiB）。
    pub segment_size_bytes: u64,
}

impl Default for WalMultiOptions {
    fn default() -> Self {
        Self {
            sync_on_write: true,
            segment_size_bytes: 64 * 1024 * 1024,
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct EntryLoc {
    seg_id: u64,
    offset: u64,
    len: u32,
}

#[derive(Serialize, Deserialize)]
#[serde(bound(
    serialize = "NodeIdOf<C>: Serialize",
    deserialize = "NodeIdOf<C>: DeserializeOwned",
))]
struct BatchMeta<C: PaxosTypeConfig> {
    truncate_from: Option<LogIndex>,
    purge_upto: Option<LogIndex>,
    promised: Option<Ballot<NodeIdOf<C>>>,
    accepted_ballot: Option<Ballot<NodeIdOf<C>>>,
    decided_idx: Option<LogIndex>,
    entry_count: u32,
}

#[derive(Serialize, Deserialize)]
#[serde(bound(
    serialize = "NodeIdOf<C>: Serialize, NodeOf<C>: Serialize",
    deserialize = "NodeIdOf<C>: DeserializeOwned, NodeOf<C>: DeserializeOwned",
))]
struct GroupMetaSnapshot<C: PaxosTypeConfig> {
    promised: Ballot<NodeIdOf<C>>,
    accepted_ballot: Ballot<NodeIdOf<C>>,
    accepted_idx: LogIndex,
    decided_idx: LogIndex,
    first_index: LogIndex,
    last_index: LogIndex,
    last_config: Option<(LogIndex, ClusterConfig<C>)>,
}

impl<C: PaxosTypeConfig> GroupMetaSnapshot<C> {
    fn from_state(st: &LogState<C>) -> Self {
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

    fn into_state(self) -> LogState<C> {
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

struct GroupIndex<C: PaxosTypeConfig> {
    state: LogState<C>,
    entries: BTreeMap<LogIndex, EntryLoc>,
    configs: BTreeMap<LogIndex, ClusterConfig<C>>,
}

impl<C: PaxosTypeConfig> GroupIndex<C> {
    fn empty() -> Self {
        Self {
            state: LogState {
                promised: Ballot::zero(),
                accepted_ballot: Ballot::zero(),
                accepted_idx: 0,
                decided_idx: 0,
                first_index: 1,
                last_index: 0,
                last_config: None,
            },
            entries: BTreeMap::new(),
            configs: BTreeMap::new(),
        }
    }
}

struct MultiSegmentInfo<G: GroupId> {
    file: Arc<File>,
    max_indices: HashMap<G, LogIndex>,
    disk_len: u64,
}

struct MultiWalIndex<G: GroupId, C: PaxosTypeConfig> {
    groups: HashMap<G, GroupIndex<C>>,
    segments: BTreeMap<u64, MultiSegmentInfo<G>>,
}

impl<G: GroupId, C: PaxosTypeConfig> MultiWalIndex<G, C> {
    fn empty() -> Self {
        Self {
            groups: HashMap::new(),
            segments: BTreeMap::new(),
        }
    }

    fn apply_group_batch(
        &mut self,
        seg_id: u64,
        group: G,
        meta: &BatchMeta<C>,
        spans: &[(LogIndex, u64, u32, Option<ClusterConfig<C>>)],
    ) -> LogState<C> {
        let g = self.groups.entry(group).or_insert_with(GroupIndex::empty);
        if let Some(upto) = meta.purge_upto {
            g.entries.retain(|i, _| *i > upto);
            g.configs.retain(|i, _| *i > upto);
            g.state.first_index = g.state.first_index.max(upto + 1);
        }
        if let Some(from) = meta.truncate_from
            && from > g.state.decided_idx
        {
            g.entries.retain(|i, _| *i < from);
            g.configs.retain(|i, _| *i < from);
            for seg in self.segments.values_mut() {
                if let Some(m) = seg.max_indices.get_mut(&group) {
                    *m = (*m).min(from - 1);
                }
            }
            g.state.last_index = from - 1;
            g.state.accepted_idx = g.state.accepted_idx.min(from - 1);
            if let Some((cfg_idx, _)) = g.state.last_config
                && cfg_idx >= from
            {
                g.state.last_config = g
                    .configs
                    .iter()
                    .next_back()
                    .map(|(&idx, c)| (idx, c.clone()));
            }
        }
        let mut max_in_seg = 0u64;
        for &(index, offset, len, ref maybe_cfg) in spans {
            if let Some(c) = maybe_cfg
                && g.state
                    .last_config
                    .as_ref()
                    .is_none_or(|(ci, _)| index >= *ci)
            {
                g.configs.insert(index, c.clone());
                g.state.last_config = Some((index, c.clone()));
            }
            g.state.last_index = g.state.last_index.max(index);
            g.state.accepted_idx = g.state.accepted_idx.max(index);
            max_in_seg = max_in_seg.max(index);
            if index >= g.state.first_index {
                g.entries.insert(
                    index,
                    EntryLoc {
                        seg_id,
                        offset,
                        len,
                    },
                );
            }
        }
        if max_in_seg > 0
            && let Some(seg) = self.segments.get_mut(&seg_id)
        {
            seg.max_indices
                .entry(group)
                .and_modify(|m| *m = (*m).max(max_in_seg))
                .or_insert(max_in_seg);
        }
        if let Some(b) = meta.promised {
            g.state.promised = g.state.promised.max(b);
        }
        if let Some(b) = meta.accepted_ballot {
            g.state.accepted_ballot = g.state.accepted_ballot.max(b);
        }
        if let Some(d) = meta.decided_idx {
            g.state.decided_idx = g.state.decided_idx.max(d);
        }
        g.state.clone()
    }

    /// 找出从最老已封口段开始的**严格连续前缀**过期段（一旦遇到仍被任意组钉住的段立刻停止），
    /// 保证磁盘保留的段后缀永远连续无空洞，防止旧段重放复活已被后续段移除的组或覆盖高水位元数据。
    fn obsolete_closed_segments(&self, active_seg_id: u64) -> Vec<u64> {
        let mut out = Vec::new();
        for (&sid, info) in &self.segments {
            if sid >= active_seg_id {
                break;
            }
            let all_dead = info.max_indices.iter().all(|(gid, &max_idx)| {
                self.groups
                    .get(gid)
                    .is_none_or(|g| g.state.first_index > max_idx)
            });
            if all_dead {
                out.push(sid);
            } else {
                break;
            }
        }
        out
    }
}

type EncodedBatchSpan<C> = (LogIndex, u64, u32, Option<ClusterConfig<C>>);
type DecodedGroupBatch<G, C> = (G, BatchMeta<C>, Vec<EncodedBatchSpan<C>>);

fn segment_path(dir: &Path, seg_id: u64) -> PathBuf {
    dir.join(format!("{SEG_PREFIX}{seg_id:08}{SEG_SUFFIX}"))
}

fn list_segment_ids(dir: &Path) -> Result<Vec<u64>, IoError> {
    let mut ids = Vec::new();
    for entry in fs::read_dir(dir).map_err(|e| storage_err(format!("read multi wal dir: {e}")))? {
        let entry = entry.map_err(|e| storage_err(format!("read multi wal entry: {e}")))?;
        let name = entry.file_name();
        let Some(s) = name.to_str() else { continue };
        if let Some(rest) = s.strip_prefix(SEG_PREFIX)
            && let Some(num) = rest.strip_suffix(SEG_SUFFIX)
            && let Ok(id) = num.parse::<u64>()
        {
            ids.push(id);
        }
    }
    ids.sort_unstable();
    Ok(ids)
}

fn open_segment_rw(dir: &Path, seg_id: u64) -> Result<File, IoError> {
    OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(segment_path(dir, seg_id))
        .map_err(|e| storage_err(format!("open multi wal seg {seg_id}: {e}")))
}

#[cfg(unix)]
fn read_exact_at(file: &File, offset: u64, buf: &mut [u8]) -> Result<(), IoError> {
    use std::os::unix::fs::FileExt;
    file.read_exact_at(buf, offset)
        .map_err(|e| storage_err(format!("multi wal pread at {offset}: {e}")))
}

#[cfg(not(unix))]
fn read_exact_at(file: &File, offset: u64, buf: &mut [u8]) -> Result<(), IoError> {
    let mut dup = file
        .try_clone()
        .map_err(|e| storage_err(format!("clone multi wal fd: {e}")))?;
    dup.seek(SeekFrom::Start(offset))
        .map_err(|e| storage_err(format!("seek multi wal {offset}: {e}")))?;
    dup.read_exact(buf)
        .map_err(|e| storage_err(format!("read multi wal {offset}: {e}")))
}

fn write_meta_atomic<G, C>(
    dir: &Path,
    list: &[(G, GroupMetaSnapshot<C>)],
    sync: bool,
) -> Result<(), IoError>
where
    G: GroupId + Serialize,
    C: PaxosTypeConfig,
    NodeIdOf<C>: Serialize,
    NodeOf<C>: Serialize,
{
    let body = codec()
        .serialize(list)
        .map_err(|e| storage_err(format!("encode multi wal meta: {e}")))?;
    let mut payload = Vec::with_capacity(2 + body.len());
    payload.extend_from_slice(&MULTI_WAL_FORMAT_VERSION.to_le_bytes());
    payload.extend_from_slice(&body);
    let len = u32::try_from(payload.len()).map_err(|_| storage_err("multi wal meta overflow"))?;
    let checksum = crc32(&payload);
    let mut buf = Vec::with_capacity(HEADER_LEN + payload.len());
    buf.extend_from_slice(&META_MAGIC);
    buf.extend_from_slice(&len.to_le_bytes());
    buf.extend_from_slice(&checksum.to_le_bytes());
    buf.extend_from_slice(&payload);

    let tmp_path = dir.join(META_TMP_FILE);
    let final_path = dir.join(META_FILE);
    {
        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp_path)
            .map_err(|e| storage_err(format!("open multi meta tmp: {e}")))?;
        f.write_all(&buf)
            .map_err(|e| storage_err(format!("write multi meta tmp: {e}")))?;
        if sync {
            f.sync_all()
                .map_err(|e| storage_err(format!("sync multi meta tmp: {e}")))?;
        }
    }
    fs::rename(&tmp_path, &final_path)
        .map_err(|e| storage_err(format!("rename multi meta: {e}")))?;
    if sync && let Ok(d) = File::open(dir) {
        let _ = d.sync_all();
    }
    Ok(())
}

fn read_meta<G, C>(dir: &Path) -> Result<Vec<(G, LogState<C>)>, IoError>
where
    G: GroupId + DeserializeOwned,
    C: PaxosTypeConfig,
    NodeIdOf<C>: DeserializeOwned,
    NodeOf<C>: DeserializeOwned,
{
    let tmp = dir.join(META_TMP_FILE);
    if tmp.exists() {
        let _ = fs::remove_file(&tmp);
    }
    let path = dir.join(META_FILE);
    if !path.exists() {
        return Ok(Vec::new());
    }
    let bytes = fs::read(&path).map_err(|e| storage_err(format!("read multi meta.bin: {e}")))?;
    if bytes.len() < HEADER_LEN || bytes[0..4] != META_MAGIC {
        return Err(storage_err("corrupted multi meta.bin header"));
    }
    let len = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
    let expected_crc = u32::from_le_bytes(bytes[8..12].try_into().unwrap());
    if HEADER_LEN + len != bytes.len() {
        return Err(storage_err("corrupted multi meta.bin length"));
    }
    let payload = &bytes[HEADER_LEN..];
    if crc32(payload) != expected_crc {
        return Err(storage_err("corrupted multi meta.bin crc32"));
    }
    if payload.len() < 2 {
        return Err(storage_err("corrupted multi meta.bin version"));
    }
    let version = u16::from_le_bytes([payload[0], payload[1]]);
    if version != MULTI_WAL_FORMAT_VERSION {
        return Err(storage_err(format!(
            "unsupported multi wal meta format version {version} (supported: {MULTI_WAL_FORMAT_VERSION})"
        )));
    }
    let list: Vec<(G, GroupMetaSnapshot<C>)> = codec()
        .deserialize(&payload[2..])
        .map_err(|e| storage_err(format!("decode multi meta.bin: {e}")))?;
    Ok(list
        .into_iter()
        .map(|(g, snap)| (g, snap.into_state()))
        .collect())
}

type EncodedMultiFrame<G, C> = (Vec<u8>, Vec<DecodedGroupBatch<G, C>>);

fn encode_write_multi_frame<G, C>(
    batches: &[(G, LogBatch<C>)],
    frame_file_offset: u64,
) -> Result<EncodedMultiFrame<G, C>, IoError>
where
    G: GroupId + Serialize,
    C: PaxosTypeConfig,
    CmdOf<C>: Serialize,
    NodeIdOf<C>: Serialize,
    NodeOf<C>: Serialize,
{
    let count =
        u32::try_from(batches.len()).map_err(|_| storage_err("multi batch count overflow"))?;
    let mut payload = Vec::with_capacity(7 + batches.len() * 64);
    payload.extend_from_slice(&MULTI_WAL_FORMAT_VERSION.to_le_bytes());
    payload.push(TAG_WRITE_MULTI);
    payload.extend_from_slice(&count.to_le_bytes());

    let mut decoded_plan = Vec::with_capacity(batches.len());
    for (group, batch) in batches {
        let g_bytes = codec()
            .serialize(group)
            .map_err(|e| storage_err(format!("encode group id: {e}")))?;
        let g_len = u32::try_from(g_bytes.len()).map_err(|_| storage_err("group id overflow"))?;
        payload.extend_from_slice(&g_len.to_le_bytes());
        payload.extend_from_slice(&g_bytes);

        let entry_count =
            u32::try_from(batch.entries.len()).map_err(|_| storage_err("entry count overflow"))?;
        let meta = BatchMeta::<C> {
            truncate_from: batch.truncate_from,
            purge_upto: batch.purge_upto,
            promised: batch.promised,
            accepted_ballot: batch.accepted_ballot,
            decided_idx: batch.decided_idx,
            entry_count,
        };
        let meta_bytes = codec()
            .serialize(&meta)
            .map_err(|e| storage_err(format!("encode batch meta: {e}")))?;
        let meta_len =
            u32::try_from(meta_bytes.len()).map_err(|_| storage_err("batch meta overflow"))?;
        payload.extend_from_slice(&meta_len.to_le_bytes());
        payload.extend_from_slice(&meta_bytes);

        let mut spans = Vec::with_capacity(batch.entries.len());
        for stored in &batch.entries {
            let e_bytes = codec()
                .serialize(&stored.entry)
                .map_err(|e| storage_err(format!("encode entry: {e}")))?;
            let e_len = u32::try_from(e_bytes.len()).map_err(|_| storage_err("entry overflow"))?;
            payload.extend_from_slice(&stored.index.to_le_bytes());
            payload.extend_from_slice(&e_len.to_le_bytes());
            let entry_offset = frame_file_offset + HEADER_LEN as u64 + payload.len() as u64;
            payload.extend_from_slice(&e_bytes);
            let cfg = match &stored.entry {
                Entry::Config(c) => Some(c.clone()),
                _ => None,
            };
            spans.push((stored.index, entry_offset, e_len, cfg));
        }
        decoded_plan.push((*group, meta, spans));
    }

    let payload_len =
        u32::try_from(payload.len()).map_err(|_| storage_err("multi wal frame overflow"))?;
    if payload_len > MAX_FRAME_LEN {
        return Err(storage_err("multi wal frame exceeds max length"));
    }
    let checksum = crc32(&payload);
    let mut frame = Vec::with_capacity(HEADER_LEN + payload.len());
    frame.extend_from_slice(&WAL_MAGIC);
    frame.extend_from_slice(&payload_len.to_le_bytes());
    frame.extend_from_slice(&checksum.to_le_bytes());
    frame.extend_from_slice(&payload);
    Ok((frame, decoded_plan))
}

fn encode_remove_group_frame<G: GroupId + Serialize>(group: G) -> Result<Vec<u8>, IoError> {
    let g_bytes = codec()
        .serialize(&group)
        .map_err(|e| storage_err(format!("encode remove group: {e}")))?;
    let g_len = u32::try_from(g_bytes.len()).map_err(|_| storage_err("group id overflow"))?;
    let mut payload = Vec::with_capacity(7 + g_bytes.len());
    payload.extend_from_slice(&MULTI_WAL_FORMAT_VERSION.to_le_bytes());
    payload.push(TAG_REMOVE_GROUP);
    payload.extend_from_slice(&g_len.to_le_bytes());
    payload.extend_from_slice(&g_bytes);

    let payload_len =
        u32::try_from(payload.len()).map_err(|_| storage_err("remove frame overflow"))?;
    let checksum = crc32(&payload);
    let mut frame = Vec::with_capacity(HEADER_LEN + payload.len());
    frame.extend_from_slice(&WAL_MAGIC);
    frame.extend_from_slice(&payload_len.to_le_bytes());
    frame.extend_from_slice(&checksum.to_le_bytes());
    frame.extend_from_slice(&payload);
    Ok(frame)
}

enum DecodedMultiFrame<G: GroupId, C: PaxosTypeConfig> {
    WriteMulti(Vec<DecodedGroupBatch<G, C>>),
    RemoveGroup(G),
}

fn decode_multi_frame<G, C>(
    payload: &[u8],
    payload_file_offset: u64,
) -> Result<DecodedMultiFrame<G, C>, IoError>
where
    G: GroupId + DeserializeOwned,
    C: PaxosTypeConfig,
    CmdOf<C>: DeserializeOwned,
    NodeIdOf<C>: DeserializeOwned,
    NodeOf<C>: DeserializeOwned,
{
    if payload.len() < 3 {
        return Err(storage_err("empty multi wal payload"));
    }
    let version = u16::from_le_bytes([payload[0], payload[1]]);
    if version != MULTI_WAL_FORMAT_VERSION {
        return Err(storage_err(format!(
            "unsupported multi wal frame format version {version} (supported: {MULTI_WAL_FORMAT_VERSION})"
        )));
    }
    let tag = payload[2];
    let mut pos = 3usize;
    match tag {
        TAG_REMOVE_GROUP => {
            if pos + 4 > payload.len() {
                return Err(storage_err("truncated remove_group len"));
            }
            let g_len = u32::from_le_bytes(payload[pos..pos + 4].try_into().unwrap()) as usize;
            pos += 4;
            if pos + g_len != payload.len() {
                return Err(storage_err("corrupted remove_group payload"));
            }
            let group: G = codec()
                .deserialize(&payload[pos..pos + g_len])
                .map_err(|e| storage_err(format!("decode remove group: {e}")))?;
            Ok(DecodedMultiFrame::RemoveGroup(group))
        }
        TAG_WRITE_MULTI => {
            if pos + 4 > payload.len() {
                return Err(storage_err("truncated write_multi count"));
            }
            let count = u32::from_le_bytes(payload[pos..pos + 4].try_into().unwrap()) as usize;
            pos += 4;
            let mut out = Vec::with_capacity(count);
            for _ in 0..count {
                if pos + 4 > payload.len() {
                    return Err(storage_err("truncated group len"));
                }
                let g_len = u32::from_le_bytes(payload[pos..pos + 4].try_into().unwrap()) as usize;
                pos += 4;
                if pos + g_len + 4 > payload.len() {
                    return Err(storage_err("truncated group bytes"));
                }
                let group: G = codec()
                    .deserialize(&payload[pos..pos + g_len])
                    .map_err(|e| storage_err(format!("decode group id: {e}")))?;
                pos += g_len;

                let meta_len =
                    u32::from_le_bytes(payload[pos..pos + 4].try_into().unwrap()) as usize;
                pos += 4;
                if pos + meta_len > payload.len() {
                    return Err(storage_err("truncated batch meta"));
                }
                let meta: BatchMeta<C> = codec()
                    .deserialize(&payload[pos..pos + meta_len])
                    .map_err(|e| storage_err(format!("decode batch meta: {e}")))?;
                pos += meta_len;

                let mut spans = Vec::with_capacity(meta.entry_count as usize);
                for _ in 0..meta.entry_count {
                    if pos + 12 > payload.len() {
                        return Err(storage_err("truncated entry header"));
                    }
                    let index = u64::from_le_bytes(payload[pos..pos + 8].try_into().unwrap());
                    let e_len = u32::from_le_bytes(payload[pos + 8..pos + 12].try_into().unwrap());
                    pos += 12;
                    let end = pos + e_len as usize;
                    if end > payload.len() {
                        return Err(storage_err("truncated entry body"));
                    }
                    let entry: Entry<C> = codec()
                        .deserialize(&payload[pos..end])
                        .map_err(|e| storage_err(format!("decode entry: {e}")))?;
                    let cfg = match entry {
                        Entry::Config(c) => Some(c),
                        _ => None,
                    };
                    spans.push((index, payload_file_offset + pos as u64, e_len, cfg));
                    pos = end;
                }
                out.push((group, meta, spans));
            }
            if pos != payload.len() {
                return Err(storage_err("multi wal payload has trailing bytes"));
            }
            Ok(DecodedMultiFrame::WriteMulti(out))
        }
        other => Err(storage_err(format!("unknown multi wal frame tag {other}"))),
    }
}

struct ActiveMultiWriter {
    dir: PathBuf,
    active_seg_id: u64,
    active_file: File,
    active_len: u64,
    opts: WalMultiOptions,
}

impl ActiveMultiWriter {
    fn rotate(&mut self) -> Result<(u64, Arc<File>), IoError> {
        let next_id = self.active_seg_id + 1;
        let file = open_segment_rw(&self.dir, next_id)?;
        let shared = Arc::new(
            file.try_clone()
                .map_err(|e| storage_err(format!("clone rotated multi seg: {e}")))?,
        );
        self.active_seg_id = next_id;
        self.active_file = file;
        self.active_len = 0;
        Ok((next_id, shared))
    }
}

/// 分段跨组共享磁盘 WAL：多组共享单次 `fsync`、低内存偏移索引、O(1) 跨组段回收。
pub struct WalMultiLog<G: GroupId, C: PaxosTypeConfig> {
    index: Arc<RwLock<MultiWalIndex<G, C>>>,
    writer: Arc<Mutex<ActiveMultiWriter>>,
}

impl<G: GroupId, C: PaxosTypeConfig> Clone for WalMultiLog<G, C> {
    fn clone(&self) -> Self {
        Self {
            index: Arc::clone(&self.index),
            writer: Arc::clone(&self.writer),
        }
    }
}

impl<G, C> WalMultiLog<G, C>
where
    G: GroupId + Serialize + DeserializeOwned,
    C: PaxosTypeConfig,
    CmdOf<C>: Serialize + DeserializeOwned,
    NodeIdOf<C>: Serialize + DeserializeOwned,
    NodeOf<C>: Serialize + DeserializeOwned,
{
    /// 打开或创建分段跨组 WAL（默认 64 MiB 段滚动）。
    ///
    /// # Errors
    /// I/O 错误或非尾帧损坏时返回 [`IoError::Storage`]。
    pub fn open(dir: impl AsRef<Path>, sync_on_write: bool) -> Result<Self, IoError> {
        Self::open_with_options(
            dir,
            WalMultiOptions {
                sync_on_write,
                ..WalMultiOptions::default()
            },
        )
    }

    /// 使用自定义选项打开或创建分段跨组 WAL 并重放建立低内存偏移索引。
    ///
    /// # Errors
    /// I/O 错误或非尾帧 CRC 损坏时返回 [`IoError::Storage`]。
    #[allow(clippy::too_many_lines)]
    pub fn open_with_options(
        dir: impl AsRef<Path>,
        opts: WalMultiOptions,
    ) -> Result<Self, IoError> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir).map_err(|e| storage_err(format!("create multi wal dir: {e}")))?;

        let mut index = MultiWalIndex::<G, C>::empty();
        for (gid, state) in read_meta::<G, C>(&dir)? {
            let mut gi = GroupIndex::empty();
            if let Some((idx, ref c)) = state.last_config {
                gi.configs.insert(idx, c.clone());
            }
            gi.state = state;
            index.groups.insert(gid, gi);
        }

        let mut seg_ids = list_segment_ids(&dir)?;
        if seg_ids.is_empty() {
            seg_ids.push(1);
        }
        let last_seg_id = *seg_ids.last().unwrap();

        let mut active_file: Option<File> = None;
        let mut active_len = 0u64;

        for &seg_id in &seg_ids {
            let is_last_seg = seg_id == last_seg_id;
            let mut file = open_segment_rw(&dir, seg_id)?;
            let file_len = file
                .metadata()
                .map_err(|e| storage_err(format!("stat multi seg {seg_id}: {e}")))?
                .len();
            let shared = Arc::new(
                file.try_clone()
                    .map_err(|e| storage_err(format!("clone multi seg {seg_id}: {e}")))?,
            );
            index.segments.insert(
                seg_id,
                MultiSegmentInfo {
                    file: shared,
                    max_indices: HashMap::new(),
                    disk_len: file_len,
                },
            );

            let mut valid_offset = 0u64;
            let mut needs_truncate = false;

            while valid_offset < file_len {
                let rem = file_len - valid_offset;
                if rem < HEADER_LEN as u64 {
                    if is_last_seg {
                        needs_truncate = true;
                        break;
                    }
                    return Err(storage_err(format!(
                        "truncated header in closed multi seg {seg_id} at {valid_offset}"
                    )));
                }
                let mut hdr = [0u8; HEADER_LEN];
                file.read_exact(&mut hdr)
                    .map_err(|e| storage_err(format!("read multi seg {seg_id} hdr: {e}")))?;
                if hdr[0..4] != WAL_MAGIC {
                    return Err(storage_err(format!(
                        "bad magic in multi seg {seg_id} at {valid_offset}"
                    )));
                }
                let len = u32::from_le_bytes(hdr[4..8].try_into().unwrap());
                let expected_crc = u32::from_le_bytes(hdr[8..12].try_into().unwrap());
                if len > MAX_FRAME_LEN {
                    return Err(storage_err("multi wal frame exceeds max length"));
                }
                let total = HEADER_LEN as u64 + u64::from(len);
                if total > rem {
                    if is_last_seg {
                        needs_truncate = true;
                        break;
                    }
                    return Err(storage_err(format!(
                        "truncated payload in closed multi seg {seg_id} at {valid_offset}"
                    )));
                }

                let mut payload = vec![0u8; len as usize];
                file.read_exact(&mut payload)
                    .map_err(|e| storage_err(format!("read multi seg {seg_id} payload: {e}")))?;
                if crc32(&payload) != expected_crc {
                    if is_last_seg && valid_offset + total == file_len {
                        needs_truncate = true;
                        break;
                    }
                    return Err(storage_err(format!(
                        "multi wal mid-file crc mismatch in seg {seg_id} at {valid_offset}"
                    )));
                }

                match decode_multi_frame::<G, C>(&payload, valid_offset + HEADER_LEN as u64)? {
                    DecodedMultiFrame::WriteMulti(batches) => {
                        for (group, meta, spans) in batches {
                            index.apply_group_batch(seg_id, group, &meta, &spans);
                        }
                    }
                    DecodedMultiFrame::RemoveGroup(group) => {
                        index.groups.remove(&group);
                    }
                }
                valid_offset += total;
            }

            if needs_truncate {
                file.set_len(valid_offset)
                    .map_err(|e| storage_err(format!("truncate multi seg {seg_id}: {e}")))?;
                if opts.sync_on_write {
                    file.sync_all()
                        .map_err(|e| storage_err(format!("sync multi seg {seg_id}: {e}")))?;
                }
            }
            if let Some(info) = index.segments.get_mut(&seg_id) {
                info.disk_len = valid_offset;
            }
            if is_last_seg {
                file.seek(SeekFrom::Start(valid_offset))
                    .map_err(|e| storage_err(format!("seek multi seg {seg_id}: {e}")))?;
                active_file = Some(file);
                active_len = valid_offset;
            }
        }

        // 过滤低于各组持久化 `first_index` 的残留索引。
        for g in index.groups.values_mut() {
            let first = g.state.first_index;
            g.entries.retain(|i, _| *i >= first);
        }

        Ok(Self {
            index: Arc::new(RwLock::new(index)),
            writer: Arc::new(Mutex::new(ActiveMultiWriter {
                dir,
                active_seg_id: last_seg_id,
                active_file: active_file.expect("at least one segment"),
                active_len,
                opts,
            })),
        })
    }

    /// 当前存在的段文件数量。
    #[must_use]
    pub fn segment_count(&self) -> usize {
        self.index.read().expect("multi wal index").segments.len()
    }

    /// 所有段文件合计磁盘占用字节数。
    #[must_use]
    pub fn file_len(&self) -> u64 {
        self.index
            .read()
            .expect("multi wal index")
            .segments
            .values()
            .map(|s| s.disk_len)
            .sum()
    }

    /// 内存偏移索引中的总条目数。
    #[must_use]
    pub fn indexed_entry_count(&self) -> usize {
        self.index
            .read()
            .expect("multi wal index")
            .groups
            .values()
            .map(|g| g.entries.len())
            .sum()
    }
}

/// 分段跨组 WAL 并发只读句柄（短读锁查偏移 + `spawn_blocking` 无锁 `pread`）。
pub struct WalMultiReader<G: GroupId, C: PaxosTypeConfig> {
    index: Arc<RwLock<MultiWalIndex<G, C>>>,
}

impl<G: GroupId, C: PaxosTypeConfig> Clone for WalMultiReader<G, C> {
    fn clone(&self) -> Self {
        Self {
            index: Arc::clone(&self.index),
        }
    }
}

impl<G, C> MultiLogReader<G, C> for WalMultiReader<G, C>
where
    G: GroupId,
    C: PaxosTypeConfig,
    CmdOf<C>: DeserializeOwned,
    NodeIdOf<C>: DeserializeOwned,
    NodeOf<C>: DeserializeOwned,
{
    async fn entries(
        &self,
        group: G,
        range: Range<LogIndex>,
    ) -> Result<Vec<StoredEntry<C>>, IoError> {
        type ReadItem = (LogIndex, Arc<File>, u64, u32);
        let items: Vec<ReadItem> = {
            let idx = self.index.read().expect("multi wal index");
            let Some(g) = idx.groups.get(&group) else {
                return Ok(Vec::new());
            };
            if range.start < g.state.first_index {
                return Err(storage_err(format!(
                    "group {group}: reading {} < first_index {}",
                    range.start, g.state.first_index
                )));
            }
            let cap = usize::try_from(range.end.saturating_sub(range.start)).unwrap_or(0);
            let mut items = Vec::with_capacity(cap);
            for i in range {
                let Some(&loc) = g.entries.get(&i) else { break };
                let Some(seg) = idx.segments.get(&loc.seg_id) else {
                    return Err(storage_err(format!(
                        "group {group}: segment {} missing for index {i}",
                        loc.seg_id
                    )));
                };
                items.push((i, Arc::clone(&seg.file), loc.offset, loc.len));
            }
            items
        };

        if items.is_empty() {
            return Ok(Vec::new());
        }

        tokio::task::spawn_blocking(move || {
            let mut out = Vec::with_capacity(items.len());
            let mut buf = Vec::new();
            for (idx, file, offset, len) in items {
                buf.resize(len as usize, 0);
                read_exact_at(&file, offset, &mut buf)?;
                let entry: Entry<C> = codec()
                    .deserialize(&buf)
                    .map_err(|e| storage_err(format!("decode multi entry {idx}: {e}")))?;
                out.push(StoredEntry { index: idx, entry });
            }
            Ok(out)
        })
        .await
        .map_err(|e| storage_err(format!("multi wal pread panic: {e}")))?
    }
}

impl<G, C> MultiLogStore<G, C> for WalMultiLog<G, C>
where
    G: GroupId + Serialize + DeserializeOwned,
    C: PaxosTypeConfig,
    CmdOf<C>: Serialize + DeserializeOwned,
    NodeIdOf<C>: Serialize + DeserializeOwned,
    NodeOf<C>: Serialize + DeserializeOwned,
{
    type Reader = WalMultiReader<G, C>;

    fn state(
        &self,
        group: G,
    ) -> impl std::future::Future<Output = Result<LogState<C>, IoError>> + Send {
        let idx = self.index.read().expect("multi wal index");
        let st = idx
            .groups
            .get(&group)
            .map_or_else(|| GroupIndex::<C>::empty().state, |g| g.state.clone());
        std::future::ready(Ok(st))
    }

    fn reader(&self) -> Self::Reader {
        WalMultiReader {
            index: Arc::clone(&self.index),
        }
    }

    #[allow(clippy::too_many_lines)]
    async fn write_multi(
        &self,
        batches: Vec<(G, LogBatch<C>)>,
    ) -> Result<Vec<(G, LogState<C>)>, IoError> {
        let index = Arc::clone(&self.index);
        let writer = Arc::clone(&self.writer);

        tokio::task::spawn_blocking(move || {
            let mut w = writer.lock().expect("multi wal writer lock");

            // 1. O(1) 轻量影子水位校验：绝不克隆条目本体，任何违约整批拒绝且不写盘。
            let has_purge = batches.iter().any(|(_, b)| b.purge_upto.is_some());
            {
                let idx = index.read().expect("multi wal index");
                let mut shadow: HashMap<G, (LogIndex, LogIndex)> = HashMap::new();
                for (group, batch) in &batches {
                    let (decided, last) = shadow.entry(*group).or_insert_with(|| {
                        idx.groups
                            .get(group)
                            .map_or((0, 0), |g| (g.state.decided_idx, g.state.last_index))
                    });
                    if let Some(from) = batch.truncate_from
                        && from <= *decided
                    {
                        return Err(storage_err(format!(
                            "group {group}: truncate_from {from} <= decided_idx {decided}"
                        )));
                    }
                    if let Some(d) = batch.decided_idx
                        && d < *decided
                    {
                        return Err(storage_err(format!(
                            "group {group}: decided_idx regressed {decided} -> {d}"
                        )));
                    }
                    if let Some(upto) = batch.purge_upto
                        && upto > *decided
                    {
                        return Err(storage_err(format!(
                            "group {group}: purge_upto {upto} > decided_idx {decided}"
                        )));
                    }
                    if let Some(first) = batch.entries.first() {
                        let expect = batch.truncate_from.unwrap_or(*last + 1);
                        if first.index != expect {
                            return Err(storage_err(format!(
                                "group {group}: append starts at {} expected {expect}",
                                first.index
                            )));
                        }
                    }
                    if !batch
                        .entries
                        .windows(2)
                        .all(|win| win[1].index == win[0].index + 1)
                    {
                        return Err(storage_err("non-contiguous entries"));
                    }
                    if let Some(from) = batch.truncate_from {
                        *last = from - 1;
                    }
                    if let Some(e) = batch.entries.last() {
                        *last = e.index;
                    }
                    if let Some(d) = batch.decided_idx {
                        *decided = d;
                    }
                }
            }

            // 2. 单帧编码并顺序追加到活跃段 + 单次 fsync。
            let seg_id = w.active_seg_id;
            let (frame, plan) = encode_write_multi_frame(&batches, w.active_len)?;
            w.active_file
                .write_all(&frame)
                .map_err(|e| storage_err(format!("write multi seg {seg_id}: {e}")))?;
            if w.opts.sync_on_write {
                w.active_file
                    .sync_all()
                    .map_err(|e| storage_err(format!("fsync multi seg {seg_id}: {e}")))?;
            }
            w.active_len += frame.len() as u64;
            let new_len = w.active_len;

            // 3. 落盘成功后提交稀疏偏移索引，并在 `purge_upto` 时先释放读/写锁再持久化 `meta.bin`（避免 fsync 阻塞并发读）。
            let (out_states, meta_snapshot, obsolete_segs) = {
                let mut idx = index.write().expect("multi wal index");
                if let Some(seg) = idx.segments.get_mut(&seg_id) {
                    seg.disk_len = new_len;
                }
                let mut out = Vec::with_capacity(plan.len());
                for (group, meta, spans) in plan {
                    let st = idx.apply_group_batch(seg_id, group, &meta, &spans);
                    out.push((group, st));
                }
                if has_purge {
                    let obs = idx.obsolete_closed_segments(seg_id);
                    let snap: Vec<(G, GroupMetaSnapshot<C>)> = idx
                        .groups
                        .iter()
                        .map(|(&gid, g)| (gid, GroupMetaSnapshot::from_state(&g.state)))
                        .collect();
                    (out, Some(snap), obs)
                } else {
                    (out, None, Vec::new())
                }
            };

            if let Some(snap) = meta_snapshot {
                write_meta_atomic(&w.dir, &snap, w.opts.sync_on_write)?;
                if !obsolete_segs.is_empty() {
                    {
                        let mut idx = index.write().expect("multi wal index");
                        for &sid in &obsolete_segs {
                            idx.segments.remove(&sid);
                        }
                    }
                    for sid in obsolete_segs {
                        let _ = fs::remove_file(segment_path(&w.dir, sid));
                    }
                }
            }

            // 4. 活跃段达阈值自动滚段。
            if w.active_len >= w.opts.segment_size_bytes.max(1) {
                let (next_id, shared) = w.rotate()?;
                index.write().expect("multi wal index").segments.insert(
                    next_id,
                    MultiSegmentInfo {
                        file: shared,
                        max_indices: HashMap::new(),
                        disk_len: 0,
                    },
                );
            }

            Ok(out_states)
        })
        .await
        .map_err(|e| storage_err(format!("multi wal write panic: {e}")))?
    }

    async fn remove_group(&self, group: G) -> Result<(), IoError> {
        let index = Arc::clone(&self.index);
        let writer = Arc::clone(&self.writer);

        tokio::task::spawn_blocking(move || {
            let mut w = writer.lock().expect("multi wal writer lock");
            let frame = encode_remove_group_frame(group)?;
            let seg_id = w.active_seg_id;
            w.active_file
                .write_all(&frame)
                .map_err(|e| storage_err(format!("write remove_group: {e}")))?;
            if w.opts.sync_on_write {
                w.active_file
                    .sync_all()
                    .map_err(|e| storage_err(format!("fsync remove_group: {e}")))?;
            }
            w.active_len += frame.len() as u64;
            let new_len = w.active_len;

            let (meta_snapshot, obsolete) = {
                let mut idx = index.write().expect("multi wal index");
                if let Some(seg) = idx.segments.get_mut(&seg_id) {
                    seg.disk_len = new_len;
                }
                idx.groups.remove(&group);
                let obs = idx.obsolete_closed_segments(seg_id);
                let snap: Vec<(G, GroupMetaSnapshot<C>)> = idx
                    .groups
                    .iter()
                    .map(|(&gid, g)| (gid, GroupMetaSnapshot::from_state(&g.state)))
                    .collect();
                (snap, obs)
            };
            write_meta_atomic(&w.dir, &meta_snapshot, w.opts.sync_on_write)?;
            if !obsolete.is_empty() {
                {
                    let mut idx = index.write().expect("multi wal index");
                    for &sid in &obsolete {
                        idx.segments.remove(&sid);
                    }
                }
                for sid in obsolete {
                    let _ = fs::remove_file(segment_path(&w.dir, sid));
                }
            }
            Ok(())
        })
        .await
        .map_err(|e| storage_err(format!("multi wal remove panic: {e}")))?
    }
}
