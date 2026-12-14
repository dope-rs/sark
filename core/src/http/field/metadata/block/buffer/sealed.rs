use crate::http::field::metadata::hpack::huffman::decoder::{Decoder, Error};
use o3::base::num::bounded;

type Pair = ([u8; 2], bounded::Usize<2>);

pub trait Sealed {
    fn read(&mut self, decoder: &mut Decoder, byte: u8) -> Result<Pair, Error>;
}

impl Sealed for () {
    fn read(&mut self, decoder: &mut Decoder, byte: u8) -> Result<Pair, Error> {
        let (bytes, count, _) = decoder.step(byte)?;
        Ok((bytes, count))
    }
}

impl Sealed for super::Scan {
    fn read(&mut self, decoder: &mut Decoder, byte: u8) -> Result<Pair, Error> {
        let (bytes, count) = ().read(decoder, byte)?;
        self.extend(&bytes[..count.get()]);
        Ok((bytes, count))
    }
}

impl Sealed for super::Value {
    fn read(&mut self, decoder: &mut Decoder, byte: u8) -> Result<Pair, Error> {
        let (bytes, count, flags) = decoder.step(byte)?;
        if count.get() != 0 {
            self.apply(flags);
        }
        Ok((bytes, count))
    }
}
