pub mod chunk;
pub mod codec;

/// Canonical response for an admitted `100-continue` expectation.
pub const CONTINUE_100: &[u8; 25] = b"HTTP/1.1 100 Continue\r\n\r\n";
