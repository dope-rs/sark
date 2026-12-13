mod private;

use o3::depot::map::ledger;
pub(in crate::http::payload::compress::dynamic::mode) use private::Private;

use crate::http::payload::compress::dynamic::{ENTRY_OVERHEAD, field, hash, insert};

/// A statically selected dynamic-table layout.
pub trait Kind: Private + ledger::Format {}

/// Complete fields committed directly by HPACK and QPACK encoders.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Direct {}

/// Fragmented fields retained transactionally by HPACK and QPACK decoders.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Staged {}

impl ledger::Format for Direct {
    type Header = hash::Seed;
    type Mode = ledger::Direct;
    const CHARGE: u32 = ENTRY_OVERHEAD as u32;
    const BITS: u32 = field::NAME_LEN_BITS;
}

impl Kind for Direct {}

impl ledger::Format for Staged {
    type Header = insert::State;
    type Mode = ledger::Staged;
    const CHARGE: u32 = ENTRY_OVERHEAD as u32;
    const BITS: u32 = field::NAME_LEN_BITS;
}

impl Kind for Staged {}
