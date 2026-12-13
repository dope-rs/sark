use crate::http::field::text::Ascii;

pub(in super::super) fn decode(high: u8, low: u8) -> Option<u8> {
    Some(Ascii::hex(high)? << 4 | Ascii::hex(low)?)
}
