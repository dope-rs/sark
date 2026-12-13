//! Allocation-free HTTP/1 syntax, framing, and admission.

pub mod field;
pub mod framing;
pub mod head;
pub mod switch;
pub mod target;

pub const CONTENT_LENGTH: &[u8] = b"Content-Length: ";

/// Canonical bodyless response establishing a classic CONNECT tunnel.
pub const CONNECT_ESTABLISHED: &[u8] = b"HTTP/1.1 200 Connection Established\r\n\r\n";
