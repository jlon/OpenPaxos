//! 各事件的处理器。每个文件只做一件事；`engine.rs` 只负责分发。

pub(crate) mod accept;
pub(crate) mod bootstrap;
pub(crate) mod io_done;
pub(crate) mod membership;
pub(crate) mod prepare;
pub(crate) mod propose;
pub(crate) mod read_index;
pub(crate) mod recv;
pub(crate) mod snapshot;
pub(crate) mod tick;
