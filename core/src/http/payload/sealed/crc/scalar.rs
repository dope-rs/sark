//! No CPU on this target admits an accelerated backend.

use crate::http::payload::sealed::crc::{enabled::Enabled, table};

/// Uninhabited: no admitted backend exists, so folding uses the table default.
#[derive(Clone, Debug)]
pub(super) enum Kernel {}

impl Kernel {
    pub(super) const AVAILABLE: Option<Self> = None;

    pub(super) fn update(_: &Enabled, value: u32, bytes: &[u8]) -> u32 {
        table::update(value, bytes)
    }
}
