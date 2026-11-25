use o3::buffer::write::Sink;
use sark_http::field::metadata::{huffman::source, integer};

use crate::hpack::encode::Mode;

pub(in crate::hpack) fn encode<W: Sink>(
    bytes: &[u8],
    mode: Mode,
    out: &mut W,
) -> Result<(), W::Error> {
    match mode {
        Mode::Shortest => {
            if let Ok(measured) = source::Source::new(bytes).try_measure() {
                let len = measured.encoded_len();
                if len < bytes.len() {
                    integer::PrefixedInt::<7>::new(len as u64).try_encode(0x80, out)?;
                    return measured.try_encode(out);
                }
            }
        }
        Mode::Plain => {}
    }
    integer::PrefixedInt::<7>::new(bytes.len() as u64).try_encode(0, out)?;
    out.write_slice(bytes)
}
