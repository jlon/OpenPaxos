//! 用 `StorageSuite` 验证本实现满足存储契约。
//!
//! 这是 `docs/DESIGN.md` §9.2 要求的「L2 契约层」：套件对**任何**实现都成立，
//! 所以它能同时验证 memstore 与被使用者自己写的 RocksDB/sled 实现。

#![allow(missing_docs)]

use openpaxos_memstore::{MemLog, MemSm};
use openpaxos_types::declare_paxos_types;

declare_paxos_types! {
    pub StoreConfig {
        NodeId = u64,
        Node = (),
        Cmd = u64,
        Instant = TestInstant,
    }
}

/// 毫秒计数器（存储层不用时间，但 `PaxosTypeConfig` 要求一个 `Instant`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
pub struct TestInstant(pub u64);

impl From<u64> for TestInstant {
    fn from(v: u64) -> Self {
        Self(v)
    }
}

impl std::ops::Add<std::time::Duration> for TestInstant {
    type Output = Self;
    fn add(self, d: std::time::Duration) -> Self {
        Self(self.0 + u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
    }
}

#[tokio::test]
async fn memstore_obeys_the_storage_contract() {
    openpaxos_testing::storage::StorageSuite::<
        StoreConfig,
        MemLog<StoreConfig>,
        MemSm<StoreConfig>,
        _,
        _,
    >::new(MemLog::<StoreConfig>::new, MemSm::<StoreConfig>::new)
    .test_all()
    .await;
}
