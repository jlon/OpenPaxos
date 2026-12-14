//! 版本化线协议封包与滚动升级兼容性测试。

use openpaxos_types::wire::{
    CURRENT_WIRE_VERSION, MAX_TLV_TAG, WireEnvelope, WireError, negotiate_version,
};

#[test]
fn v1_golden_round_trip_and_optional_tlv_forward_compatibility() {
    // 1. v1 黄金往返。
    let v1 = WireEnvelope::v1(b"paxos-accept-decide-body".to_vec());
    let encoded = v1.encode().expect("encode v1");
    let decoded = WireEnvelope::decode(&encoded, CURRENT_WIRE_VERSION, &[]).expect("decode v1");
    assert_eq!(decoded, v1);

    // 2. 模拟滚动升级：v2 节点发送带未知「非关键」TLV 扩展的帧（min_reader_version = 1），
    //    v1 节点必须能无损解码核心消息体并安全跳过未知非关键扩展。
    let v2_forward_compat = WireEnvelope {
        format_version: 2,
        min_reader_version: 1,
        flags: 0,
        body: b"v2-compatible-message".to_vec(),
        extensions: Vec::new(),
    }
    .with_optional_ext(42, b"trace-id-abc".to_vec())
    .with_optional_ext(99, vec![1, 2, 3, 4]);

    let bytes = v2_forward_compat.encode().expect("encode v2 optional");
    let v1_decoded = WireEnvelope::decode(&bytes, 1, &[]).expect("v1 must accept optional ext");
    assert_eq!(v1_decoded.body, b"v2-compatible-message");
    assert_eq!(v1_decoded.extension(42), Some(b"trace-id-abc".as_slice()));
    let zero_copy_body = WireEnvelope::decode_body_slice(&bytes, 1, &[]).expect("zero-copy decode");
    assert_eq!(zero_copy_body, b"v2-compatible-message");
}

#[test]
fn unknown_critical_extension_and_incompatible_min_version_are_rejected() {
    // 1. 未知关键扩展（critical = true）：v1 节点必须拒绝；识别该 tag 的 v2 节点可正常解码。
    let env_crit = WireEnvelope::v1(b"body".to_vec()).with_critical_ext(7, b"new-quorum".to_vec());
    let bytes = env_crit.encode().expect("encode critical");
    assert_eq!(
        WireEnvelope::decode(&bytes, 1, &[]),
        Err(WireError::UnknownCriticalExtension(7))
    );
    let ok = WireEnvelope::decode(&bytes, 1, &[7]).expect("known critical tag succeeds");
    assert_eq!(ok.extension(7), Some(b"new-quorum".as_slice()));

    // 2. min_reader_version = 2 的不兼容破坏性帧：v1 节点必须显式报错。
    let breaking = WireEnvelope {
        format_version: 2,
        min_reader_version: 2,
        flags: 0,
        body: b"v2-only".to_vec(),
        extensions: Vec::new(),
    };
    let bytes = breaking.encode().expect("encode breaking");
    assert_eq!(
        WireEnvelope::decode(&bytes, 1, &[]),
        Err(WireError::IncompatibleVersion {
            min_reader: 2,
            supported_max: 1,
        })
    );
    assert!(WireEnvelope::decode(&bytes, 2, &[]).is_ok());

    // 3. 越界 tag / 坏魔数 / 截断 / 尾部垃圾校验。
    let bad_tag = WireEnvelope::v1(vec![]).with_optional_ext(MAX_TLV_TAG + 1, vec![]);
    assert_eq!(
        bad_tag.encode(),
        Err(WireError::TagOutOfRange(MAX_TLV_TAG + 1))
    );

    let mut corrupted = WireEnvelope::v1(b"abc".to_vec()).encode().unwrap();
    corrupted[0] ^= 0xFF;
    assert_eq!(
        WireEnvelope::decode(&corrupted, 1, &[]),
        Err(WireError::BadMagic)
    );

    let mut with_garbage = WireEnvelope::v1(b"abc".to_vec()).encode().unwrap();
    with_garbage.push(0xAA);
    assert_eq!(
        WireEnvelope::decode(&with_garbage, 1, &[]),
        Err(WireError::Truncated)
    );
}

#[test]
fn handshake_version_negotiation_matrix() {
    assert_eq!(negotiate_version(1, 1, 1, 1), Some(1));
    assert_eq!(negotiate_version(1, 2, 1, 1), Some(1));
    assert_eq!(negotiate_version(1, 3, 2, 4), Some(3));
    assert_eq!(negotiate_version(1, 1, 2, 3), None);
    assert_eq!(negotiate_version(3, 2, 1, 4), None);
}
