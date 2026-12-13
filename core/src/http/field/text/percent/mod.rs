//! Printable field text encoding and in-place percent decoding.
//! Encoding escapes percent and bytes outside printable ASCII. Decoding keeps
//! malformed escapes literal and replaces each invalid UTF-8 byte with `?`.

mod decoder;
mod error;
pub(super) mod octet;

pub use decoder::Decoder;
pub use error::Error;
