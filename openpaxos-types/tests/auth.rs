//! SHA-256（FIPS 180-4）、HMAC-SHA256（RFC 4231）与握手挑战-响应认证测试。

use openpaxos_types::auth::{
    HandshakeClaims, ct_eq, generate_nonce, hmac_sha256, sha256, sign_handshake, verify_handshake,
};

fn to_hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(s, "{b:02x}");
    }
    s
}

#[test]
fn sha256_matches_nist_official_vectors() {
    // Empty string
    assert_eq!(
        to_hex(&sha256(b"")),
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    );
    // "abc"
    assert_eq!(
        to_hex(&sha256(b"abc")),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    // Multi-block input (> 64 bytes)
    assert_eq!(
        to_hex(&sha256(
            b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"
        )),
        "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1"
    );
}

#[test]
fn hmac_sha256_matches_rfc4231_vectors() {
    // RFC 4231 Test Case 1
    let key1 = [0x0bu8; 20];
    assert_eq!(
        to_hex(&hmac_sha256(&key1, b"Hi There")),
        "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7"
    );
    // RFC 4231 Test Case 2 ("Jefe")
    assert_eq!(
        to_hex(&hmac_sha256(b"Jefe", b"what do ya want for nothing?")),
        "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
    );
    // RFC 4231 Test Case 6 (key > 64 bytes -> hashed key path)
    let key6 = [0xaau8; 131];
    assert_eq!(
        to_hex(&hmac_sha256(
            &key6,
            b"Test Using Larger Than Block-Size Key - Hash Key First"
        )),
        "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54"
    );
}

#[test]
fn challenge_response_handshake_verifies_and_rejects_tampering() {
    let psk = b"cluster-shared-secret-key-2026";
    let nonce1 = generate_nonce();
    let nonce2 = generate_nonce();
    assert_ne!(nonce1, nonce2, "nonces must be unique per connection");

    let claims = HandshakeClaims {
        magic: *b"OPXT",
        min_version: 1,
        max_version: 1,
        cluster_id: 42,
        sender_bytes: b"node-1",
        nonce: &nonce1,
    };
    let mac = sign_handshake(psk, &claims);
    assert!(verify_handshake(psk, &claims, &mac));
    // Wrong key / replayed nonce / wrong cluster_id / tampered sender must all fail.
    assert!(!verify_handshake(b"wrong-key", &claims, &mac));
    assert!(!verify_handshake(
        psk,
        &HandshakeClaims {
            nonce: &nonce2,
            ..claims
        },
        &mac
    ));
    assert!(!verify_handshake(
        psk,
        &HandshakeClaims {
            cluster_id: 99,
            ..claims
        },
        &mac
    ));
    assert!(!verify_handshake(
        psk,
        &HandshakeClaims {
            sender_bytes: b"node-2",
            ..claims
        },
        &mac
    ));
    assert!(ct_eq(&mac, &mac));
    assert!(!ct_eq(&mac, &[0u8; 32]));
}
