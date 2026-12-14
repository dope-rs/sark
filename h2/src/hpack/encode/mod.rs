use o3::{alloc, buffer::write::Sink};
use sark_core::http::{
    field::metadata::{hpack::huffman::source, integer},
    payload::compress::dynamic::table::delta::buffer,
};

mod encoder;
pub mod fields;

pub use encoder::Encoder;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error<E = alloc::Error> {
    Write(E),
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Create {
    Table(alloc::Error),
    Buffer(buffer::Error),
}

#[repr(u8)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Plain,
    Shortest,
}

impl Mode {
    fn literal<W: Sink>(self, prefix: u8, name: &[u8], out: &mut W) -> Result<(), W::Error> {
        out.write_byte(prefix)?;
        self.write(name, out)
    }

    fn write<W: Sink>(self, bytes: &[u8], out: &mut W) -> Result<(), W::Error> {
        if self == Self::Shortest
            && let Ok(measured) = source::Source::new(bytes).try_measure()
        {
            let len = measured.encoded_len();
            if len < bytes.len() {
                integer::PrefixedInt::<7>::new(len as u64).try_encode(0x80, out)?;
                return measured.try_encode(out);
            }
        }
        integer::PrefixedInt::<7>::new(bytes.len() as u64).try_encode(0, out)?;
        out.write_slice(bytes)
    }
}

const _: () = assert!(core::mem::size_of::<Mode>() == core::mem::size_of::<bool>());
