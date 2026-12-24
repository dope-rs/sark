use dope_manifold::io;
use sark::pack::rows;

mod block;
pub(crate) use block::Block;

/// a section that nobody can read
pub(crate) struct Broken;

impl From<rows::Fault> for Broken {
    fn from(_: rows::Fault) -> Self {
        Self
    }
}

/// what the encoder of a peer says: it keeps no rows with us, and may say no more than that
pub(crate) fn encoder(input: &mut io::Input<'_>) -> crate::Result<()> {
    /// a capacity of 0, RFC 9204 4.3.1
    const NONE: u8 = 0x20;
    let bytes = input.bytes();
    if bytes.iter().any(|byte| *byte != NONE) {
        return Err(crate::Code::Encoder);
    }
    input.take(bytes.len());
    Ok(())
}

/// what its decoder says: we never name a row, so it can only have given a stream up
pub(crate) fn decoder(input: &mut io::Input<'_>) -> crate::Result<()> {
    while let [first, rest @ ..] = input.bytes() {
        let size = match first {
            0x40..0x7f => 1,
            0x7f => match rest.iter().position(|byte| *byte < 128) {
                Some(at @ ..8) => at + 2,
                Some(8) if rest[8] < 64 => 10,
                None if rest.len() < 9 => break,
                _ => return Err(crate::Code::Decoder),
            },
            _ => return Err(crate::Code::Decoder),
        };
        input.take(size);
    }
    Ok(())
}
