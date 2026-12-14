//! 可滚动升级的版本化线协议封包（`WireEnvelope` + TLV 前向兼容扩展 + 握手版本协商）。
//!
//! 本模块零外部依赖、零 `unsafe`，供所有网络传输层（如 `TcpNet`、`TcpMultiNet` 或用户自定义 gRPC/QUIC）
//! 统一封装协议帧，确保集群在跨版本灰度发布期间安全互通：
//!
//! - **前向兼容可选扩展**：未知的非关键 TLV（`critical == false`）会被旧版节点安全保留/跳过；
//! - **强安全边界**：若新版本写入了旧版无法安全忽略的关键扩展（`critical == true` 且 tag 未知），
//!   或 `min_reader_version > supported_max_version`，旧版节点会立刻返回明确的 [`WireError`] 拒绝，
//!   绝不静默误解协议语义。
//!
//! # 二进制布局（Little-Endian）
//!
//! ```text
//! [magic: 4B "OPXW"]
//! [format_version: u16][min_reader_version: u16][flags: u16]
//! [body_len: u32][body: body_len bytes]
//! [ext_count: u16]
//! repeated ext_count times:
//!   [raw_tag: u16 (bit15=critical, bit0..14=tag)][val_len: u32][val: val_len bytes]
//! ```

use core::fmt;

/// 线协议封包魔数。
pub const WIRE_MAGIC: [u8; 4] = *b"OPXW";
/// 当前线协议主格式版本。
pub const CURRENT_WIRE_VERSION: u16 = 1;
/// 当前实现支持的最低兼容协议版本。
pub const MIN_SUPPORTED_WIRE_VERSION: u16 = 1;
/// 单帧解码允许的最大载荷字节数（64 MiB）。
pub const MAX_WIRE_PAYLOAD_BYTES: usize = 64 * 1024 * 1024;
/// TLV 最高位掩码：置位表示「关键扩展」，旧版若不识别必须拒收。
const TLV_CRITICAL_BIT: u16 = 0x8000;
/// 合法 TLV 标签号最大值（低 15 位）。
pub const MAX_TLV_TAG: u16 = 0x7FFF;

const FIXED_HEADER_LEN: usize = 4 + 2 + 2 + 2 + 4;

/// 线协议编解码与版本协商错误。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WireError {
    /// 帧头魔数不匹配（非 `OPXW`）。
    BadMagic,
    /// 帧被截断或尾部存在多余字节。
    Truncated,
    /// 对端要求的最低读取版本高于本地支持上限。
    IncompatibleVersion {
        /// 帧声明的最低可解码版本。
        min_reader: u16,
        /// 本地支持的最高版本。
        supported_max: u16,
    },
    /// 遇到无法识别的关键扩展标签（`critical == true`）。
    UnknownCriticalExtension(u16),
    /// 扩展标签越界（超过 15 位上限 [`MAX_TLV_TAG`]）。
    TagOutOfRange(u16),
    /// 载荷或扩展体积超过上限。
    OversizedPayload(usize),
}

impl fmt::Display for WireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BadMagic => f.write_str("wire envelope bad magic"),
            Self::Truncated => f.write_str("wire envelope truncated or trailing bytes"),
            Self::IncompatibleVersion {
                min_reader,
                supported_max,
            } => write!(
                f,
                "wire envelope requires reader version >= {min_reader}, local max is {supported_max}"
            ),
            Self::UnknownCriticalExtension(tag) => {
                write!(f, "wire envelope contains unknown critical TLV tag {tag}")
            }
            Self::TagOutOfRange(tag) => write!(f, "TLV tag {tag} exceeds max {MAX_TLV_TAG}"),
            Self::OversizedPayload(len) => write!(f, "wire payload length {len} exceeds limit"),
        }
    }
}

impl std::error::Error for WireError {}

/// 可扩展 TLV 元数据字段（用于灰度特性开关、追踪 ID、校验扩展等）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlvField {
    /// 扩展标签号（范围 `0..=0x7FFF`）。
    pub tag: u16,
    /// `true` 表示旧版若不识别该 tag 必须拒绝；`false` 表示旧版可安全忽略。
    pub critical: bool,
    /// 扩展载荷字节。
    pub value: Vec<u8>,
}

/// 版本化线协议封包。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireEnvelope {
    /// 写入方使用的格式版本。
    pub format_version: u16,
    /// 读取方必须达到的最低兼容版本。
    pub min_reader_version: u16,
    /// 保留标志位（当前版本为 0）。
    pub flags: u16,
    /// 协议消息体（如 `bincode(Message<C>)`）。
    pub body: Vec<u8>,
    /// 尾部 TLV 扩展字段列表。
    pub extensions: Vec<TlvField>,
}

impl WireEnvelope {
    /// 使用当前协议版本 v1 封装消息体（无扩展字段）。
    #[must_use]
    pub const fn v1(body: Vec<u8>) -> Self {
        Self {
            format_version: CURRENT_WIRE_VERSION,
            min_reader_version: MIN_SUPPORTED_WIRE_VERSION,
            flags: 0,
            body,
            extensions: Vec::new(),
        }
    }

    /// 附加一条非关键（前向兼容）TLV 扩展。
    #[must_use]
    pub fn with_optional_ext(mut self, tag: u16, value: Vec<u8>) -> Self {
        self.extensions.push(TlvField {
            tag,
            critical: false,
            value,
        });
        self
    }

    /// 附加一条关键 TLV 扩展（不识别该 tag 的旧版节点将拒绝解码）。
    #[must_use]
    pub fn with_critical_ext(mut self, tag: u16, value: Vec<u8>) -> Self {
        self.extensions.push(TlvField {
            tag,
            critical: true,
            value,
        });
        self
    }

    /// 按指定 tag 查找扩展载荷。
    #[must_use]
    pub fn extension(&self, tag: u16) -> Option<&[u8]> {
        self.extensions
            .iter()
            .find(|ext| ext.tag == tag)
            .map(|ext| ext.value.as_slice())
    }

    /// 编码为紧凑的 Little-Endian 字节帧。
    ///
    /// # Errors
    /// 载荷超限或 TLV 标签超过 [`MAX_TLV_TAG`] 时返回 [`WireError`]。
    pub fn encode(&self) -> Result<Vec<u8>, WireError> {
        if self.body.len() > MAX_WIRE_PAYLOAD_BYTES {
            return Err(WireError::OversizedPayload(self.body.len()));
        }
        let body_len = u32::try_from(self.body.len())
            .map_err(|_| WireError::OversizedPayload(self.body.len()))?;
        let ext_count = u16::try_from(self.extensions.len())
            .map_err(|_| WireError::OversizedPayload(self.extensions.len()))?;

        let mut total_size = FIXED_HEADER_LEN + self.body.len() + 2;
        for ext in &self.extensions {
            if ext.tag > MAX_TLV_TAG {
                return Err(WireError::TagOutOfRange(ext.tag));
            }
            if ext.value.len() > MAX_WIRE_PAYLOAD_BYTES {
                return Err(WireError::OversizedPayload(ext.value.len()));
            }
            total_size = total_size
                .checked_add(6 + ext.value.len())
                .ok_or(WireError::OversizedPayload(usize::MAX))?;
        }
        if total_size > MAX_WIRE_PAYLOAD_BYTES + 1024 * 1024 {
            return Err(WireError::OversizedPayload(total_size));
        }

        let mut out = Vec::with_capacity(total_size);
        out.extend_from_slice(&WIRE_MAGIC);
        out.extend_from_slice(&self.format_version.to_le_bytes());
        out.extend_from_slice(&self.min_reader_version.to_le_bytes());
        out.extend_from_slice(&self.flags.to_le_bytes());
        out.extend_from_slice(&body_len.to_le_bytes());
        out.extend_from_slice(&self.body);
        out.extend_from_slice(&ext_count.to_le_bytes());
        for ext in &self.extensions {
            let raw_tag = if ext.critical {
                ext.tag | TLV_CRITICAL_BIT
            } else {
                ext.tag
            };
            let val_len = u32::try_from(ext.value.len())
                .map_err(|_| WireError::OversizedPayload(ext.value.len()))?;
            out.extend_from_slice(&raw_tag.to_le_bytes());
            out.extend_from_slice(&val_len.to_le_bytes());
            out.extend_from_slice(&ext.value);
        }
        Ok(out)
    }

    /// 解码并执行滚动升级版本门禁与关键扩展校验。
    ///
    /// - 若 `min_reader_version > supported_max_version`，返回 [`WireError::IncompatibleVersion`]；
    /// - 若存在 `critical == true` 且不在 `known_critical_tags` 中的 TLV，返回 [`WireError::UnknownCriticalExtension`]；
    /// - 未知的非关键 TLV 会被安全保留（跳过校验），保证高版本发向低版本的前向兼容性。
    ///
    /// # Errors
    /// 魔数错误、截断、版本不兼容或含未知关键扩展时返回 [`WireError`]。
    pub fn decode(
        bytes: &[u8],
        supported_max_version: u16,
        known_critical_tags: &[u16],
    ) -> Result<Self, WireError> {
        if bytes.len() < FIXED_HEADER_LEN + 2 {
            return Err(WireError::Truncated);
        }
        if bytes[0..4] != WIRE_MAGIC {
            return Err(WireError::BadMagic);
        }
        let format_version = u16::from_le_bytes([bytes[4], bytes[5]]);
        let min_reader_version = u16::from_le_bytes([bytes[6], bytes[7]]);
        let flags = u16::from_le_bytes([bytes[8], bytes[9]]);
        let body_len = u32::from_le_bytes([bytes[10], bytes[11], bytes[12], bytes[13]]) as usize;

        if min_reader_version > supported_max_version {
            return Err(WireError::IncompatibleVersion {
                min_reader: min_reader_version,
                supported_max: supported_max_version,
            });
        }
        if body_len > MAX_WIRE_PAYLOAD_BYTES {
            return Err(WireError::OversizedPayload(body_len));
        }

        let mut pos = FIXED_HEADER_LEN;
        let body_end = pos.checked_add(body_len).ok_or(WireError::Truncated)?;
        if body_end + 2 > bytes.len() {
            return Err(WireError::Truncated);
        }
        let body = bytes[pos..body_end].to_vec();
        pos = body_end;

        let ext_count = u16::from_le_bytes([bytes[pos], bytes[pos + 1]]) as usize;
        pos += 2;
        let mut extensions = Vec::with_capacity(ext_count.min(32));
        for _ in 0..ext_count {
            if pos + 6 > bytes.len() {
                return Err(WireError::Truncated);
            }
            let raw_tag = u16::from_le_bytes([bytes[pos], bytes[pos + 1]]);
            let val_len = u32::from_le_bytes([
                bytes[pos + 2],
                bytes[pos + 3],
                bytes[pos + 4],
                bytes[pos + 5],
            ]) as usize;
            pos += 6;
            if val_len > MAX_WIRE_PAYLOAD_BYTES {
                return Err(WireError::OversizedPayload(val_len));
            }
            let val_end = pos.checked_add(val_len).ok_or(WireError::Truncated)?;
            if val_end > bytes.len() {
                return Err(WireError::Truncated);
            }
            let critical = (raw_tag & TLV_CRITICAL_BIT) != 0;
            let tag = raw_tag & MAX_TLV_TAG;
            if critical && !known_critical_tags.contains(&tag) {
                return Err(WireError::UnknownCriticalExtension(tag));
            }
            extensions.push(TlvField {
                tag,
                critical,
                value: bytes[pos..val_end].to_vec(),
            });
            pos = val_end;
        }
        if pos != bytes.len() {
            return Err(WireError::Truncated);
        }

        Ok(Self {
            format_version,
            min_reader_version,
            flags,
            body,
            extensions,
        })
    }

    /// 零拷贝热路径解码：完整校验魔数、版本门禁与所有 TLV 关键扩展，零堆分配直接返回 `body` 切片。
    ///
    /// # Errors
    /// 魔数错误、截断、版本不兼容或含未知关键扩展时返回 [`WireError`]。
    pub fn decode_body_slice<'a>(
        bytes: &'a [u8],
        supported_max_version: u16,
        known_critical_tags: &[u16],
    ) -> Result<&'a [u8], WireError> {
        if bytes.len() < FIXED_HEADER_LEN + 2 {
            return Err(WireError::Truncated);
        }
        if bytes[0..4] != WIRE_MAGIC {
            return Err(WireError::BadMagic);
        }
        let min_reader_version = u16::from_le_bytes([bytes[6], bytes[7]]);
        let body_len = u32::from_le_bytes([bytes[10], bytes[11], bytes[12], bytes[13]]) as usize;
        if min_reader_version > supported_max_version {
            return Err(WireError::IncompatibleVersion {
                min_reader: min_reader_version,
                supported_max: supported_max_version,
            });
        }
        if body_len > MAX_WIRE_PAYLOAD_BYTES {
            return Err(WireError::OversizedPayload(body_len));
        }
        let mut pos = FIXED_HEADER_LEN;
        let body_end = pos.checked_add(body_len).ok_or(WireError::Truncated)?;
        if body_end + 2 > bytes.len() {
            return Err(WireError::Truncated);
        }
        let body = &bytes[pos..body_end];
        pos = body_end;
        let ext_count = u16::from_le_bytes([bytes[pos], bytes[pos + 1]]) as usize;
        pos += 2;
        for _ in 0..ext_count {
            if pos + 6 > bytes.len() {
                return Err(WireError::Truncated);
            }
            let raw_tag = u16::from_le_bytes([bytes[pos], bytes[pos + 1]]);
            let val_len = u32::from_le_bytes([
                bytes[pos + 2],
                bytes[pos + 3],
                bytes[pos + 4],
                bytes[pos + 5],
            ]) as usize;
            pos += 6;
            if val_len > MAX_WIRE_PAYLOAD_BYTES {
                return Err(WireError::OversizedPayload(val_len));
            }
            let val_end = pos.checked_add(val_len).ok_or(WireError::Truncated)?;
            if val_end > bytes.len() {
                return Err(WireError::Truncated);
            }
            let critical = (raw_tag & TLV_CRITICAL_BIT) != 0;
            let tag = raw_tag & MAX_TLV_TAG;
            if critical && !known_critical_tags.contains(&tag) {
                return Err(WireError::UnknownCriticalExtension(tag));
            }
            pos = val_end;
        }
        if pos != bytes.len() {
            return Err(WireError::Truncated);
        }
        Ok(body)
    }
}

/// 握手期协议版本区间协商：取 `[local_min, local_max]` 与 `[remote_min, remote_max]` 交集的最高版本。
///
/// 无交集时返回 `None`，双方应立即断开连接拒绝建链。
#[must_use]
pub const fn negotiate_version(
    local_min: u16,
    local_max: u16,
    remote_min: u16,
    remote_max: u16,
) -> Option<u16> {
    if local_min > local_max || remote_min > remote_max {
        return None;
    }
    let lo = if local_min > remote_min {
        local_min
    } else {
        remote_min
    };
    let hi = if local_max < remote_max {
        local_max
    } else {
        remote_max
    };
    if lo <= hi { Some(hi) } else { None }
}
