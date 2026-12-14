use sark_core::http::{
    field::{Indexing, metadata::block},
    payload::compress::dynamic::Field,
};

use crate::qpack::{
    Literal,
    decoder::{Error, inputs},
    statics,
};

fn indexing(first: u8, mask: u8) -> Indexing {
    if first & mask == 0 {
        Indexing::Allowed
    } else {
        Indexing::Never
    }
}

pub(crate) trait Access<'a> {
    fn table(&self) -> &statics::Table<'a>;
    fn resolve<const POST: bool>(&self, byte: u8, index: u64) -> Result<Field<'a>, Error>;
}

impl<'a> Access<'a> for statics::Table<'a> {
    fn table(&self) -> &Self {
        self
    }

    fn resolve<const POST: bool>(&self, byte: u8, index: u64) -> Result<Field<'a>, Error> {
        Err(Error::DynamicDisabled { byte, index })
    }
}

impl<'a> Access<'a> for inputs::Dynamic<'a> {
    fn table(&self) -> &statics::Table<'a> {
        &statics::TABLE
    }

    fn resolve<const POST: bool>(&self, _: u8, index: u64) -> Result<Field<'a>, Error> {
        if POST {
            self.table.post_base(self.required, self.base, index)
        } else {
            self.table.pre_base(self.required, self.base, index)
        }
        .map_err(Error::DynamicReference)
    }
}

pub(super) enum Name<'a, B> {
    Known(block::Named<'a>),
    Literal(Literal<B>),
}

pub(super) enum Line<'a, B> {
    Indexed(block::Named<'a>, block::Valued<'a>),
    Literal(Name<'a, B>, Literal<B>, Indexing),
}

pub(super) fn read<'a, I: inputs::Input>(
    input: &mut I,
    first: (u8, usize),
    access: &impl Access<'a>,
) -> Result<Line<'a, I::Bytes>, Error> {
    let byte = first.0;
    Ok(match byte {
        0x80.. => {
            let index = input.prefixed::<6>(first)?;
            if byte & 0x40 != 0 {
                let entry = access.table().resolve(index)?;
                Line::Indexed(entry.name(), entry.valued())
            } else {
                let field = access.resolve::<false>(byte, index)?;
                Line::Indexed(field.name(), field.valued())
            }
        }
        0x40..=0x7f => {
            let index = input.prefixed::<4>(first)?;
            let value = input.value()?;
            let name = if byte & 0x10 != 0 {
                access.table().resolve(index)?.name()
            } else {
                access.resolve::<false>(byte, index)?.name()
            };
            Line::Literal(Name::Known(name), value, indexing(byte, 0x20))
        }
        0x20..=0x3f => {
            let name = input.literal::<3>(first)?;
            Line::Literal(Name::Literal(name), input.value()?, indexing(byte, 0x10))
        }
        0x10..=0x1f => {
            let index = input.prefixed::<4>(first)?;
            let field = access.resolve::<true>(byte, index)?;
            Line::Indexed(field.name(), field.valued())
        }
        0x00..=0x0f => {
            let index = input.prefixed::<3>(first)?;
            let value = input.value()?;
            let name = access.resolve::<true>(byte, index)?.name();
            Line::Literal(Name::Known(name), value, indexing(byte, 0x08))
        }
    })
}
