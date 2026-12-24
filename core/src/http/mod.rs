use crate::request;

mod cookie;
mod hex;
mod html;
mod ticket;
pub use cookie::Cookie;
pub use hex::Hex;
pub use html::Html;
pub use ticket::Ticket;

/// two digits as this framework writes them, in small letters
fn pair(digits: [u8; 2]) -> Result<u8, request::Invalid> {
    use o3::{data::bytes::scan, proof::decimal::Printer};
    match scan::Hex::pair(digits) {
        Ok(byte) if Printer::hex(byte) == digits => Ok(byte),
        _ => Err(request::Invalid::Type),
    }
}
