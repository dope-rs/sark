use o3::{alloc, buffer::write::Sink};
use sark_core::http::field::metadata::{
    hpack::huffman::source::{Measured, Overflow, Source},
    integer::PrefixedInt,
    map::record::Entry,
    strings::Encoding,
};

pub struct Literal<'a>(pub Entry<'a>);

#[derive(Debug)]
pub enum Error {
    Huffman(Overflow),
    Length { encoded: usize },
    Write(alloc::Error),
}

impl Literal<'_> {
    pub fn try_encode(self, indexing: bool, encoding: Encoding) -> Result<Vec<u8>, Error> {
        let mut block = Vec::new();
        block
            .write_byte(if indexing { 0x40 } else { 0 })
            .map_err(Error::Write)?;
        for bytes in [self.0.name, self.0.value] {
            match encoding {
                Encoding::Plain => Self::try_plain(bytes, &mut block),
                Encoding::Huffman => {
                    let measured = Source::new(bytes).try_measure().map_err(Error::Huffman)?;
                    Self::try_huffman(measured, measured.encoded_len(), &mut block)
                }
            }
            .map_err(Error::Write)?;
        }
        Ok(block)
    }

    pub fn try_bad_tail(self) -> Result<Vec<u8>, Error> {
        let mut block = Vec::new();
        block.write_byte(0x40).map_err(Error::Write)?;
        Self::try_plain(self.0.name, &mut block).map_err(Error::Write)?;
        let measured = Source::new(self.0.value)
            .try_measure()
            .map_err(Error::Huffman)?;
        let encoded = measured.encoded_len();
        let len = encoded.checked_add(4).ok_or(Error::Length { encoded })?;
        Self::try_huffman(measured, len, &mut block).map_err(Error::Write)?;
        block.write_slice(&[0xff; 4]).map_err(Error::Write)?;
        Ok(block)
    }

    pub(super) fn try_shortest(bytes: &[u8], out: &mut Vec<u8>) -> Result<(), alloc::Error> {
        if let Ok(measured) = Source::new(bytes).try_measure()
            && measured.encoded_len() < bytes.len()
        {
            return Self::try_huffman(measured, measured.encoded_len(), out);
        }
        Self::try_plain(bytes, out)
    }

    fn try_plain(bytes: &[u8], out: &mut Vec<u8>) -> Result<(), alloc::Error> {
        PrefixedInt::<7>::new(bytes.len() as u64).try_encode(0, out)?;
        out.write_slice(bytes)
    }

    fn try_huffman(
        measured: Measured<'_>,
        len: usize,
        out: &mut Vec<u8>,
    ) -> Result<(), alloc::Error> {
        PrefixedInt::<7>::new(len as u64).try_encode(0x80, out)?;
        measured.try_encode(out)
    }
}
