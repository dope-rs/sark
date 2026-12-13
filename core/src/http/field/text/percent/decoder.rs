use core::ops::Range;

use o3::buffer::pool::{Repair, RepairError, packed::fold::Field};

use crate::http::field::text::percent::octet;

pub struct Decoder<'a>(Repair<'a>);

impl<'a> Decoder<'a> {
    pub fn try_new(
        bytes: &'a mut [u8],
        source: Range<usize>,
        dst: usize,
    ) -> Result<Self, RepairError> {
        Repair::try_new(bytes, source, dst).map(Self)
    }

    pub fn decode(self) -> Range<usize> {
        self.0.decode::<b'%'>(octet::decode)
    }

    pub fn repair<const N: usize>(field: Field<'a, N>) -> Result<(), RepairError> {
        field.repair::<b'%'>(octet::decode)
    }
}
