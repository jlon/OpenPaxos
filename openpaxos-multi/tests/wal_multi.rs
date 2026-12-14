//! 分段跨组共享 WAL 测试：跨组段滚动、O(1) 跨组段回收、`pread` 重启校验、撕裂尾截断与中部损坏拒启。

use openpaxos_multi::{MultiLogReader, MultiLogStore, WalMultiLog, WalMultiOptions};
use openpaxos_types::{Ballot, Entry, LogBatch, StoredEntry, declare_paxos_types};
use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

declare_paxos_types! {
    MultiWalTest { NodeId = u64, Node = String, Cmd = String }
}

static COUNTER: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "openpaxos-multi-wal-{tag}-{}-{id}",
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

fn entry(index: u64, val: &str) -> StoredEntry<MultiWalTest> {
    StoredEntry {
        index,
        entry: Entry::Normal(val.to_string()),
    }
}

#[tokio::test]
async fn cross_group_segment_rotation_gc_and_reopen_pread() {
    let dir = TempDir::new("seg-gc");
    let opts = WalMultiOptions {
        sync_on_write: false,
        segment_size_bytes: 512,
    };
    let wal: WalMultiLog<u64, MultiWalTest> =
        WalMultiLog::open_with_options(dir.path(), opts).expect("open multi wal");

    // 4 个组交错写入 12 条日志，强制跨越多段滚动。
    for i in 1..=12u64 {
        let batches: Vec<(u64, LogBatch<MultiWalTest>)> = (1..=4u64)
            .map(|g| {
                (
                    g,
                    LogBatch {
                        entries: vec![entry(i, &format!("g{g}-payload-{i:04}-xxxxxxxxxxxx"))],
                        promised: Some(Ballot {
                            config_id: 0,
                            round: 1,
                            priority: 0,
                            node_id: 1,
                        }),
                        accepted_ballot: Some(Ballot {
                            config_id: 0,
                            round: 1,
                            priority: 0,
                            node_id: 1,
                        }),
                        decided_idx: Some(i),
                        ..Default::default()
                    },
                )
            })
            .collect();
        wal.write_multi(batches).await.expect("write_multi");
    }

    let segs_before = wal.segment_count();
    assert!(
        segs_before >= 3,
        "expected segment rotation across 4 groups, got {segs_before}"
    );

    // 只 purge 组 1..=3（组 4 仍需旧段）-> 最早的已封口段不能被误删！
    let partial_purge: Vec<(u64, LogBatch<MultiWalTest>)> = (1..=3u64)
        .map(|g| {
            (
                g,
                LogBatch {
                    purge_upto: Some(10),
                    ..Default::default()
                },
            )
        })
        .collect();
    wal.write_multi(partial_purge).await.expect("partial purge");
    assert_eq!(
        wal.segment_count(),
        segs_before,
        "segment must NOT be deleted while group 4 still references it"
    );

    // 校验组 4 仍可通过无锁 pread 读回最早段里的日志 1..=12。
    let reader = wal.reader();
    let g4_all = reader.entries(4, 1..13).await.expect("read group 4");
    assert_eq!(g4_all.len(), 12);

    // 删除组 4（或 purge 组 4）-> 旧段中所有存活组都已越过，触发 O(1) 跨组删段！
    wal.remove_group(4).await.expect("remove group 4");
    assert!(
        wal.segment_count() < segs_before,
        "expected cross-group segment GC after removing last pinning group (before={segs_before}, after={})",
        wal.segment_count()
    );

    // 重启后元数据、剩余索引、被删组状态全部精确还原。
    drop(wal);
    let reopened: WalMultiLog<u64, MultiWalTest> =
        WalMultiLog::open_with_options(dir.path(), opts).expect("reopen");
    for g in 1..=3u64 {
        let st = reopened.state(g).await.expect("state");
        assert_eq!(st.first_index, 11);
        assert_eq!(st.last_index, 12);
        let tail = reopened.reader().entries(g, 11..13).await.expect("tail");
        assert_eq!(tail.len(), 2);
        assert_eq!(tail[0].index, 11);
        assert_eq!(tail[1].index, 12);
    }
    let g4_st = reopened.state(4).await.expect("removed group state");
    assert_eq!(g4_st.last_index, 0);
}

#[tokio::test]
async fn torn_tail_truncates_cleanly_and_mid_file_corruption_fails() {
    let dir = TempDir::new("corrupt");
    let opts = WalMultiOptions {
        sync_on_write: false,
        segment_size_bytes: 64 * 1024,
    };
    let wal: WalMultiLog<u64, MultiWalTest> =
        WalMultiLog::open_with_options(dir.path(), opts).expect("open");
    for i in 1..=3u64 {
        wal.write_multi(vec![(
            1,
            LogBatch {
                entries: vec![entry(i, &format!("v{i}"))],
                decided_idx: Some(i),
                ..Default::default()
            },
        )])
        .await
        .expect("write");
    }
    drop(wal);

    // 1. 活跃段末尾写入半帧撕裂垃圾 -> 重启自动截断并保留前 3 条。
    let seg1 = dir.path().join("segment-00000001.wal");
    {
        let mut f = OpenOptions::new().append(true).open(&seg1).unwrap();
        f.write_all(b"OPXM\xff\x00\x00\x00\x11\x22\x33\x44partial")
            .unwrap();
    }
    let recovered: WalMultiLog<u64, MultiWalTest> =
        WalMultiLog::open_with_options(dir.path(), opts).expect("recover torn tail");
    assert_eq!(recovered.state(1).await.unwrap().last_index, 3);
    drop(recovered);

    // 2. 破坏第一帧内部字节（中部损坏）-> 重启必须显式报错拒绝启动！
    let mut bytes = Vec::new();
    OpenOptions::new()
        .read(true)
        .open(&seg1)
        .unwrap()
        .read_to_end(&mut bytes)
        .unwrap();
    let corrupt_pos = 16.min(bytes.len() - 1);
    bytes[corrupt_pos] ^= 0xFF;
    let mut f = OpenOptions::new().write(true).open(&seg1).unwrap();
    f.seek(SeekFrom::Start(0)).unwrap();
    f.write_all(&bytes).unwrap();
    drop(f);

    let err = WalMultiLog::<u64, MultiWalTest>::open_with_options(dir.path(), opts);
    assert!(err.is_err(), "mid-file corruption must be rejected");
}
