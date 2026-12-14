//! 零外部依赖、零 `unsafe` 传输层集群认证原语（FIPS 180-4 SHA-256 + RFC 2104 HMAC-SHA256 + 常量时间比对）。
//!
//! 用于集群节点间 TCP 握手的挑战-响应（Challenge-Response）鉴权：
//! 1. 监听端接纳连接后立刻生成 32 字节一次性随机数 `nonce` 发送给连接方；
//! 2. 连接方使用共享集群密钥（PSK）计算 `HMAC-SHA256(psk, magic || min_ver || max_ver || cluster_id || sender || nonce)`；
//! 3. 监听端在常量时间内验证签名，拒绝任何未授权、错密钥或跨集群节点接入，且防止重放攻击。

use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

const K: [u32; 64] = [
    0x428a_2f98,
    0x7137_4491,
    0xb5c0_fbcf,
    0xe9b5_dba5,
    0x3956_c25b,
    0x59f1_11f1,
    0x923f_82a4,
    0xab1c_5ed5,
    0xd807_aa98,
    0x1283_5b01,
    0x2431_85be,
    0x550c_7dc3,
    0x72be_5d74,
    0x80de_b1fe,
    0x9bdc_06a7,
    0xc19b_f174,
    0xe49b_69c1,
    0xefbe_4786,
    0x0fc1_9dc6,
    0x240c_a1cc,
    0x2de9_2c6f,
    0x4a74_84aa,
    0x5cb0_a9dc,
    0x76f9_88da,
    0x983e_5152,
    0xa831_c66d,
    0xb003_27c8,
    0xbf59_7fc7,
    0xc6e0_0bf3,
    0xd5a7_9147,
    0x06ca_6351,
    0x1429_2967,
    0x27b7_0a85,
    0x2e1b_2138,
    0x4d2c_6dfc,
    0x5338_0d13,
    0x650a_7354,
    0x766a_0abb,
    0x81c2_c92e,
    0x9272_2c85,
    0xa2bf_e8a1,
    0xa81a_664b,
    0xc24b_8b70,
    0xc76c_51a3,
    0xd192_e819,
    0xd699_0624,
    0xf40e_3585,
    0x106a_a070,
    0x19a4_c116,
    0x1e37_6c08,
    0x2748_774c,
    0x34b0_bcb5,
    0x391c_0cb3,
    0x4ed8_aa4a,
    0x5b9c_ca4f,
    0x682e_6ff3,
    0x748f_82ee,
    0x78a5_636f,
    0x84c8_7814,
    0x8cc7_0208,
    0x90be_fffa,
    0xa450_6ceb,
    0xbef9_a3f7,
    0xc671_78f2,
];

const IV: [u32; 8] = [
    0x6a09_e667,
    0xbb67_ae85,
    0x3c6e_f372,
    0xa54f_f53a,
    0x510e_527f,
    0x9b05_688c,
    0x1f83_d9ab,
    0x5be0_cd19,
];

#[allow(clippy::many_single_char_names)]
fn compress_block(state: &mut [u32; 8], block: &[u8; 64]) {
    let mut w = [0u32; 64];
    for (i, chunk) in block.chunks_exact(4).enumerate() {
        w[i] = u32::from_be_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
    }
    for i in 16..64 {
        let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
        let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
        w[i] = w[i - 16]
            .wrapping_add(s0)
            .wrapping_add(w[i - 7])
            .wrapping_add(s1);
    }

    let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h] = *state;
    for i in 0..64 {
        let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
        let ch = (e & f) ^ ((!e) & g);
        let temp1 = h
            .wrapping_add(s1)
            .wrapping_add(ch)
            .wrapping_add(K[i])
            .wrapping_add(w[i]);
        let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
        let maj = (a & b) ^ (a & c) ^ (b & c);
        let temp2 = s0.wrapping_add(maj);

        h = g;
        g = f;
        f = e;
        e = d.wrapping_add(temp1);
        d = c;
        c = b;
        b = a;
        a = temp1.wrapping_add(temp2);
    }

    state[0] = state[0].wrapping_add(a);
    state[1] = state[1].wrapping_add(b);
    state[2] = state[2].wrapping_add(c);
    state[3] = state[3].wrapping_add(d);
    state[4] = state[4].wrapping_add(e);
    state[5] = state[5].wrapping_add(f);
    state[6] = state[6].wrapping_add(g);
    state[7] = state[7].wrapping_add(h);
}

/// 标准 FIPS 180-4 SHA-256 哈希。
#[must_use]
pub fn sha256(data: &[u8]) -> [u8; 32] {
    let mut state = IV;
    let mut chunks = data.chunks_exact(64);
    for chunk in chunks.by_ref() {
        let block: &[u8; 64] = chunk.try_into().unwrap();
        compress_block(&mut state, block);
    }

    let rem = chunks.remainder();
    let mut tail = [0u8; 128];
    tail[..rem.len()].copy_from_slice(rem);
    tail[rem.len()] = 0x80;
    let total_len = if rem.len() < 56 { 64 } else { 128 };
    let bit_len = (data.len() as u64).wrapping_mul(8);
    tail[total_len - 8..total_len].copy_from_slice(&bit_len.to_be_bytes());

    let b0: &[u8; 64] = tail[0..64].try_into().unwrap();
    compress_block(&mut state, b0);
    if total_len == 128 {
        let b1: &[u8; 64] = tail[64..128].try_into().unwrap();
        compress_block(&mut state, b1);
    }

    let mut out = [0u8; 32];
    for (i, &word) in state.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

/// 标准 RFC 2104 HMAC-SHA256 消息认证码。
#[must_use]
pub fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut key_block = [0u8; 64];
    if key.len() > 64 {
        let hashed = sha256(key);
        key_block[..32].copy_from_slice(&hashed);
    } else {
        key_block[..key.len()].copy_from_slice(key);
    }

    let mut inner = Vec::with_capacity(64 + data.len());
    for &b in &key_block {
        inner.push(b ^ 0x36);
    }
    inner.extend_from_slice(data);
    let inner_hash = sha256(&inner);

    let mut outer = [0u8; 96];
    for (i, &b) in key_block.iter().enumerate() {
        outer[i] = b ^ 0x5c;
    }
    outer[64..96].copy_from_slice(&inner_hash);
    sha256(&outer)
}

/// 常量时间字节比对（防止基于提前返回的计时侧信道攻击）。
#[must_use]
pub fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

static NONCE_COUNTER: AtomicU64 = AtomicU64::new(1);

/// 生成每连接唯一的 32 字节防重放挑战随机数（Unix 优先读取 OS CSPRNG `/dev/urandom`）。
#[must_use]
pub fn generate_nonce() -> [u8; 32] {
    #[cfg(unix)]
    {
        use std::io::Read as _;
        if let Ok(mut f) = std::fs::File::open("/dev/urandom") {
            let mut buf = [0u8; 32];
            if f.read_exact(&mut buf).is_ok() {
                return buf;
            }
        }
    }
    let seq = NONCE_COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let mut h1 = RandomState::new().build_hasher();
    h1.write_u64(seq);
    let r1 = h1.finish();
    let mut h2 = RandomState::new().build_hasher();
    h2.write_u128(nanos);
    let r2 = h2.finish();
    let mut seed = [0u8; 40];
    seed[0..8].copy_from_slice(&seq.to_le_bytes());
    seed[8..24].copy_from_slice(&nanos.to_le_bytes());
    seed[24..32].copy_from_slice(&r1.to_le_bytes());
    seed[32..40].copy_from_slice(&r2.to_le_bytes());
    sha256(&seed)
}

/// 集群握手鉴权签名绑定的完整上下文声明（防止跨集群、跨版本与重放攻击）。
#[derive(Debug, Clone, Copy)]
pub struct HandshakeClaims<'a> {
    /// 传输协议魔数（如 `b"OPXT"` / `b"OPXM"`）。
    pub magic: [u8; 4],
    /// 发送方支持的最低线协议版本。
    pub min_version: u16,
    /// 发送方支持的最高线协议版本。
    pub max_version: u16,
    /// 逻辑集群编号。
    pub cluster_id: u64,
    /// 发送方节点 ID 的确定性字节编码。
    pub sender_bytes: &'a [u8],
    /// 服务端为本连接下发的 32 字节一次性挑战随机数。
    pub nonce: &'a [u8; 32],
}

/// 计算集群握手挑战-响应签名。
#[must_use]
pub fn sign_handshake(psk: &[u8], claims: &HandshakeClaims<'_>) -> [u8; 32] {
    let mut transcript = Vec::with_capacity(4 + 2 + 2 + 8 + 4 + claims.sender_bytes.len() + 32);
    transcript.extend_from_slice(&claims.magic);
    transcript.extend_from_slice(&claims.min_version.to_le_bytes());
    transcript.extend_from_slice(&claims.max_version.to_le_bytes());
    transcript.extend_from_slice(&claims.cluster_id.to_le_bytes());
    let sender_len = u32::try_from(claims.sender_bytes.len()).unwrap_or(u32::MAX);
    transcript.extend_from_slice(&sender_len.to_le_bytes());
    transcript.extend_from_slice(claims.sender_bytes);
    transcript.extend_from_slice(claims.nonce);
    hmac_sha256(psk, &transcript)
}

/// 常量时间校验集群握手挑战-响应签名。
#[must_use]
pub fn verify_handshake(psk: &[u8], claims: &HandshakeClaims<'_>, mac: &[u8; 32]) -> bool {
    let expected = sign_handshake(psk, claims);
    ct_eq(&expected, mac)
}
