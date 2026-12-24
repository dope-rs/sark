//! gzip by libdeflate, which has no Rust of its own

mod engine;
mod reader;
pub(super) use engine::Engine;
pub(super) use reader::Reader;
