//! 一次性回执通道。

/// 引擎完成（或放弃）一次请求时的错误。
///
/// **不带 `C`**：引擎持有 `Responder`，如果带 `C` 就会让 `pending` 表多一个泛型参数，
/// 与「引擎只泛型化到 TypeConfig」的设计冲突。
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RespondError {
    /// 本节点此刻不受理这类请求（不是 leader，或正在退出）。
    ///
    /// **与 [`Self::Shutdown`] 分开**：这条意味着「换个节点试试」，
    /// 调用方应该转给 leader（`ClientWriteError::ForwardToLeader`）。
    Dropped,
    /// 节点正在关闭，请求不会再被处理。
    ///
    /// 单独一条的理由：把它映射成 `ForwardToLeader` 会误导调用方去重试另一个节点，
    /// 但真实原因是**本节点要下线了**——该重试的是同一批节点里的其他存活者，
    /// 而不是「换成 leader」。更要紧的是它不可重试为「成功」：批可能已经提交，
    /// 客户端必须自己去验证（`PROTOCOL.md` §7）。
    Shutdown,
    /// 条目被新 leader 覆盖（`truncate_from` 抹掉了它），永远不会 decide。
    Overwritten,
    /// 入口限流：在途请求数超过 `max_pending_requests`。
    ///
    /// 与 [`IoError::Busy`](crate::IoError::Busy) 不是一回事：
    /// 这个表示「你被拒了」（客户端自己退避重试），那个表示「存储/状态机暂时做不到」（引擎自己重试）。
    Busy,
    /// 引擎进入 fail-stop。
    Fatal(crate::Fatal),
}

impl core::fmt::Display for RespondError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Dropped => f.write_str("request dropped"),
            Self::Shutdown => f.write_str("node is shutting down"),
            Self::Overwritten => f.write_str("log entry overwritten by a newer leader"),
            Self::Busy => f.write_str("too many pending requests"),
            Self::Fatal(e) => write!(f, "engine stopped: {e}"),
        }
    }
}

impl core::error::Error for RespondError {}

/// 引擎进入 fail-stop 的原因。
///
/// 与 [`IoError`](crate::IoError) 的区别：`IoError` 是外部的、可重试的；
/// `Fatal` 是我们自己的不变式被打破，继续跑只会把错误放大。
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fatal {
    /// `decided_idx` 试图回退。
    DecidedRegressed {
        /// 回退前的值。
        from: u64,
        /// 试图改成。
        to: u64,
    },
    /// 日志出现缺口。
    LogGap {
        /// 缺口起点。
        first: u64,
        /// 缺口终点。
        last: u64,
    },
}

impl core::fmt::Display for Fatal {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::DecidedRegressed { from, to } => {
                write!(f, "decided_idx would regress from {from} to {to}")
            }
            Self::LogGap { first, last } => write!(f, "log gap in [{first}, {last}]"),
        }
    }
}

impl core::error::Error for Fatal {}

/// 未应答就要被丢弃时该发什么错误。
///
/// 存在的唯一理由：[`Responder`] 的 `Drop` 必须能构造一个「没人答你」的错误，
/// 而错误类型是泛型的。用 trait 而不是给 `Drop` 加约束（Rust 不允许特化 `Drop`）。
pub trait Unsent: Sized {
    /// 请求被丢弃、没人应答。
    fn unsent() -> Self;
}

impl Unsent for RespondError {
    fn unsent() -> Self {
        Self::Dropped
    }
}

/// 一次性回执。
///
/// `Drop` 时若未应答，自动发 [`Unsent::unsent`]——否则客户端会永久挂起
/// （openraft 的 `Responder` 正是在这一点上容易出错）。
///
/// 错误类型默认是 [`RespondError`]：绝大多数回执走它。自举（`InitializeError`）是
/// 唯一的例外——那时还没有集群，`ForwardToLeader` / `Overwritten` 这些概念都不存在，
/// 硬塞进 `RespondError` 会逼调用方为不可能的分支写代码。
pub struct Responder<T, E = RespondError> {
    tx: Option<RespondFn<T, E>>,
    /// `Drop` 用的「没人答你」错误。
    ///
    /// 存成函数指针而不是给 `Drop` 加 `E: Unsent` 约束：**Rust 不允许 `Drop` impl
    /// 带结构体没有的约束**（`E0367`）。这样 `struct` 与 `Drop` 都不需要 bound。
    unsent: fn() -> E,
}

/// 回执回调。起别名是因为 `Option<Box<dyn FnOnce ...>>` 直接写进字段太难读。
type RespondFn<T, E> = Box<dyn FnOnce(Result<T, E>) + Send + Sync>;

impl<T, E: Unsent> Responder<T, E> {
    /// 用闭包构造（测试与 runtime 用）。
    pub fn new(tx: impl FnOnce(Result<T, E>) + Send + Sync + 'static) -> Self {
        Self {
            tx: Some(Box::new(tx)),
            unsent: E::unsent,
        }
    }
}

impl<T, E> Responder<T, E> {
    /// 完成请求。重复调用无效果（`self` 被消耗，天然只有一次）。
    pub fn send(mut self, value: Result<T, E>) {
        if let Some(tx) = self.tx.take() {
            tx(value);
        }
    }
}

impl<T, E> core::fmt::Debug for Responder<T, E> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str("Responder")
    }
}

impl<T, E> Drop for Responder<T, E> {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            tx(Err((self.unsent)()));
        }
    }
}
