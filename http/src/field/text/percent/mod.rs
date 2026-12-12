//! Printable field text encoding and in-place percent decoding.
//! Encoding escapes percent and bytes outside printable ASCII. Decoding keeps
//! malformed escapes literal and replaces each invalid UTF-8 byte with `?`.

pub mod decoder;
mod error;
pub(crate) mod octet;
mod scan;

pub use error::Error;
