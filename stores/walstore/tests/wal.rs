//! `openpaxos-walstore` 分段 WAL 契约、段滚动、O(1) 删段与崩溃恢复测试。

use openpaxos_memstore::MemSm;
use openpaxos_testing::storage::StorageSuite;
use openpaxos_types::{
    Ballot, Entry, LogBatch, LogReader, LogStore, StoredEntry, declare_paxos_types,
};
use openpaxos_walstore::{WalLog, WalOptions};
use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

declare_paxos_types! {
    WalTest { NodeId = u64, Node = String, Cmd = String }
}

static COUNTER: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "openpaxos-walstore-{tag}-{}-{id}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create temp dir");
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn walstore_passes_full_storage_suite() {
    let root = TempDir::new("suite");
    let seq = AtomicU64::new(0);
    let suite = StorageSuite::<WalTest, WalLog<WalTest>, MemSm<WalTest>, _, _>::new(
        || {
            let sub = root
                .path()
                .join(format!("case-{}", seq.fetch_add(1, Ordering::Relaxed)));
            WalLog::open_with_options(
                sub,
                WalOptions {
                    sync_on_write: false,
                    segment_size_bytes: 256, // 极小段阈值，让契约测试顺带覆盖跨段读写与截断！
                },
            )
            .expect("open wal")
        },
        MemSm::<WalTest>::new,
    );
    suite.test_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn wal_survives_close_and_reopen_with_fsync() {
    let dir = TempDir::new("reopen");
    let ballot = Ballot::new(1, 3, 2, 1);
    {
        let mut log = WalLog::<WalTest>::open(dir.path()).expect("open");
        log.write(LogBatch {
            entries: vec![
                StoredEntry {
                    index: 1,
                    entry: Entry::Normal("alpha".to_owned()),
                },
                StoredEntry {
                    index: 2,
                    entry: Entry::Normal("beta".to_owned()),
                },
                StoredEntry {
                    index: 3,
                    entry: Entry::Blank,
                },
            ],
            promised: Some(ballot),
            accepted_ballot: Some(ballot),
            decided_idx: Some(2),
            ..LogBatch::default()
        })
        .await
        .expect("write 1");

        // 截断未 decide 的第 3 条并替换为新条目。
        log.write(LogBatch {
            truncate_from: Some(3),
            entries: vec![StoredEntry {
                index: 3,
                entry: Entry::Normal("gamma".to_owned()),
            }],
            decided_idx: Some(3),
            ..LogBatch::default()
        })
        .await
        .expect("write 2");
    }

    let mut reopened = WalLog::<WalTest>::open(dir.path()).expect("reopen");
    let st = reopened.state().await.expect("state");
    assert_eq!(st.promised, ballot);
    assert_eq!(st.accepted_ballot, ballot);
    assert_eq!(st.accepted_idx, 3);
    assert_eq!(st.decided_idx, 3);
    assert_eq!(st.first_index, 1);
    assert_eq!(st.last_index, 3);

    let entries = reopened.reader().entries(1..4).await.expect("entries");
    assert_eq!(entries.len(), 3);
    assert_eq!(entries[0].entry, Entry::Normal("alpha".to_owned()));
    assert_eq!(entries[1].entry, Entry::Normal("beta".to_owned()));
    assert_eq!(entries[2].entry, Entry::Normal("gamma".to_owned()));
}

#[tokio::test(flavor = "multi_thread")]
async fn wal_recovers_from_torn_tail_frame_and_continues_writing() {
    let dir = TempDir::new("torn");
    {
        let mut log = WalLog::<WalTest>::open(dir.path()).expect("open");
        log.write(LogBatch {
            entries: vec![StoredEntry {
                index: 1,
                entry: Entry::Normal("durable".to_owned()),
            }],
            decided_idx: Some(1),
            ..LogBatch::default()
        })
        .await
        .expect("write");
    }

    // 在活跃段末尾注入撕裂尾帧（有效 magic + 声称 64B，但只写了 5B 垃圾）。
    {
        let mut f = OpenOptions::new()
            .append(true)
            .open(dir.path().join("segment-00000001.wal"))
            .expect("open raw segment");
        f.write_all(b"OPXW").unwrap();
        f.write_all(&64u32.to_le_bytes()).unwrap();
        f.write_all(&0xDEAD_BEEFu32.to_le_bytes()).unwrap();
        f.write_all(&[1, 2, 3, 4, 5]).unwrap();
        f.sync_all().unwrap();
    }

    let mut recovered = WalLog::<WalTest>::open(dir.path()).expect("recover torn tail");
    let st = recovered.state().await.expect("state");
    assert_eq!(st.last_index, 1);
    assert_eq!(st.decided_idx, 1);

    let st2 = recovered
        .write(LogBatch {
            entries: vec![StoredEntry {
                index: 2,
                entry: Entry::Normal("after-recovery".to_owned()),
            }],
            decided_idx: Some(2),
            ..LogBatch::default()
        })
        .await
        .expect("append after recovery");
    assert_eq!(st2.last_index, 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn segmented_wal_rotates_and_purges_old_segments_in_o1_without_rewriting() {
    let dir = TempDir::new("segmented-purge");
    let opts = WalOptions {
        sync_on_write: false,
        segment_size_bytes: 512, // 强制切出多个段文件
    };
    let segs_before;
    let bytes_before;
    {
        let mut log = WalLog::<WalTest>::open_with_options(dir.path(), opts).expect("open");
        for i in 1..=60u64 {
            log.write(LogBatch {
                entries: vec![StoredEntry {
                    index: i,
                    entry: Entry::Normal(format!("payload-{i:04}-{}", "x".repeat(80))),
                }],
                decided_idx: Some(i),
                ..LogBatch::default()
            })
            .await
            .expect("write");
        }
        segs_before = log.segment_count();
        bytes_before = log.file_len();
        assert!(
            segs_before >= 6,
            "60 条 100B 记录在 512B 段阈值下必须滚动出多个段，实际={segs_before}"
        );

        // purge 到 45：直接 unlink 已封口旧段，段数与磁盘体积必须显著下降！
        log.write(LogBatch {
            purge_upto: Some(45),
            ..LogBatch::default()
        })
        .await
        .expect("purge");
        assert!(
            log.segment_count() < segs_before,
            "purge 后必须删除旧段: before={segs_before}, after={}",
            log.segment_count()
        );
        assert!(
            log.file_len() < bytes_before,
            "purge 后磁盘占用必须下降: before={bytes_before}, after={}",
            log.file_len()
        );
        assert_eq!(log.indexed_entry_count(), 15);
    }

    // 重启后验证被删段区间报错，剩余 46..=60 跨段无锁 pread 完整可读！
    let mut reopened = WalLog::<WalTest>::open_with_options(dir.path(), opts).expect("reopen");
    let st = reopened.state().await.expect("state");
    assert_eq!(st.first_index, 46);
    assert_eq!(st.last_index, 60);
    assert_eq!(st.decided_idx, 60);
    assert!(reopened.reader().entries(1..5).await.is_err());
    let tail = reopened.reader().entries(46..61).await.expect("tail");
    assert_eq!(tail.len(), 15);
    assert_eq!(tail[0].index, 46);
    assert_eq!(tail[14].index, 60);
}

#[tokio::test(flavor = "multi_thread")]
async fn wal_rejects_mid_file_corruption_loudly() {
    let dir = TempDir::new("corrupt");
    {
        let mut log = WalLog::<WalTest>::open(dir.path()).expect("open");
        for i in 1..=3u64 {
            log.write(LogBatch {
                entries: vec![StoredEntry {
                    index: i,
                    entry: Entry::Normal(format!("entry-{i}")),
                }],
                decided_idx: Some(i),
                ..LogBatch::default()
            })
            .await
            .expect("write");
        }
    }

    // 翻转第 1 帧 payload 中的 1 字节（后面还有第 2、3 帧）。
    {
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(dir.path().join("segment-00000001.wal"))
            .expect("open raw segment");
        f.seek(SeekFrom::Start(14)).unwrap();
        let mut byte = [0u8; 1];
        f.read_exact(&mut byte).unwrap();
        byte[0] ^= 0xFF;
        f.seek(SeekFrom::Start(14)).unwrap();
        f.write_all(&byte).unwrap();
        f.sync_all().unwrap();
    }

    assert!(
        WalLog::<WalTest>::open(dir.path()).is_err(),
        "文件中部 CRC 损坏必须拒绝打开，不能静默丢弃已提交日志"
    );
}

#[test]
fn wal_rejects_unsupported_future_format_version() {
    let dir = TempDir::new("future-ver");
    // 构造一个 CRC32 完全合法但 WAL_FORMAT_VERSION = 99 的未来格式段帧。
    let mut payload = Vec::new();
    payload.extend_from_slice(&99u16.to_le_bytes());
    payload.extend_from_slice(&0u32.to_le_bytes());
    let mut crc = 0xFFFF_FFFFu32;
    for &b in &payload {
        crc ^= u32::from(b);
        for _ in 0..8 {
            crc = if crc & 1 != 0 {
                0xEDB8_8320 ^ (crc >> 1)
            } else {
                crc >> 1
            };
        }
    }
    let crc = !crc;
    let mut frame = Vec::new();
    frame.extend_from_slice(b"OPXW");
    frame.extend_from_slice(&(u32::try_from(payload.len()).unwrap()).to_le_bytes());
    frame.extend_from_slice(&crc.to_le_bytes());
    frame.extend_from_slice(&payload);
    std::fs::write(dir.path().join("segment-00000001.wal"), frame).unwrap();

    let err = WalLog::<WalTest>::open(dir.path())
        .err()
        .expect("future WAL format version must be rejected");
    assert!(
        err.to_string()
            .contains("unsupported wal frame format version 99"),
        "unexpected error: {err}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn wal_inspect_and_unsafe_force_config_recover_surviving_node() {
    use openpaxos_types::{BothQuorums, ClusterConfig, Majority, QuorumRule};
    use std::collections::BTreeMap;

    let dir = TempDir::new("disaster-recovery");
    {
        let mut log = WalLog::<WalTest>::open(dir.path()).expect("open");
        let voters3: BTreeMap<u64, String> = (1..=3u64).map(|id| (id, format!("n{id}"))).collect();
        let maj3 = Majority::new(voters3.keys().copied()).expect("maj3");
        let q3 = BothQuorums::Single {
            read: QuorumRule::Majority(maj3.clone()),
            write: QuorumRule::Majority(maj3),
        };
        let mut cfg3 = ClusterConfig::<WalTest>::new(voters3, q3).expect("cfg3");
        cfg3.config_id = 1;
        log.write(LogBatch {
            entries: vec![
                StoredEntry {
                    index: 1,
                    entry: Entry::Config(cfg3),
                },
                StoredEntry {
                    index: 2,
                    entry: Entry::Normal("important-tx-1".into()),
                },
                StoredEntry {
                    index: 3,
                    entry: Entry::Normal("important-tx-2".into()),
                },
            ],
            promised: Some(Ballot::new(1, 3, 0, 1)),
            accepted_ballot: Some(Ballot::new(1, 3, 0, 1)),
            decided_idx: Some(3),
            ..LogBatch::default()
        })
        .await
        .expect("seed 3-node wal");
    }

    // 1. 只读巡检必须完整报告段号、帧数与 3 节点拓扑。
    let report = WalLog::<WalTest>::inspect(dir.path()).expect("inspect");
    assert_eq!(report.segment_ids, vec![1]);
    assert_eq!(report.frame_count, 1);
    assert_eq!(report.indexed_entries, 3);
    assert_eq!(report.state.decided_idx, 3);
    assert_eq!(report.state.last_config.as_ref().unwrap().1.voters.len(), 3);

    // 2. 模拟节点 2、3 永久损毁：在节点 1 的 WAL 上离线强制单节点配置逃生。
    let mut voters1 = BTreeMap::new();
    voters1.insert(1, "n1".into());
    let maj1 = Majority::new(voters1.keys().copied()).expect("maj1");
    let q1 = BothQuorums::Single {
        read: QuorumRule::Majority(maj1.clone()),
        write: QuorumRule::Majority(maj1),
    };
    let forced_cfg = ClusterConfig::<WalTest>::new(voters1, q1).expect("cfg1");
    let new_state =
        WalLog::<WalTest>::unsafe_force_config(dir.path(), forced_cfg).expect("force config");
    assert_eq!(new_state.decided_idx, 4);
    let (cfg_idx, cfg) = new_state.last_config.expect("forced config persisted");
    assert_eq!(cfg_idx, 4);
    assert_eq!(cfg.config_id, 2, "config_id must strictly increment");
    assert_eq!(cfg.voters.len(), 1);
    assert!(cfg.voters.contains_key(&1));

    // 3. 重新打开 WAL：原有全部已提交数据无损保留，且新单节点配置生效。
    let mut reopened = WalLog::<WalTest>::open(dir.path()).expect("reopen recovered");
    let st = reopened.state().await.expect("state");
    assert_eq!(st.decided_idx, 4);
    let entries = reopened.reader().entries(1..5).await.expect("read entries");
    assert_eq!(entries.len(), 4);
    assert_eq!(entries[1].entry, Entry::Normal("important-tx-1".into()));
    assert_eq!(entries[2].entry, Entry::Normal("important-tx-2".into()));
    assert!(matches!(entries[3].entry, Entry::Config(_)));
}
