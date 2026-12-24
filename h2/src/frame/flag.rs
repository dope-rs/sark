//! the flags of a frame, RFC 9113 6: what a bit says hangs on the kind

pub(crate) const ACK: u8 = 1;
/// END_STREAM
pub(crate) const LAST: u8 = 1;
/// END_HEADERS
pub(crate) const WHOLE: u8 = 4;
pub(crate) const PADDED: u8 = 8;
/// PRIORITY
pub(crate) const WEIGHED: u8 = 32;
