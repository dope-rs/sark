use std::num::NonZero;

use o3::buffer::pool;
use sark_http::{
    field::{
        self, Indexing,
        metadata::map::{self, record::Entry},
        storage::Lower,
    },
    literal,
    payload::response::headers::{self, Application},
};

use crate::common::field::blocks;

pub trait Invalid: Sized {
    fn try_invalid(len: NonZero<usize>) -> Result<Self, blocks::Error>;
}

impl Invalid for pool::Span {
    fn try_invalid(len: NonZero<usize>) -> Result<Self, blocks::Error> {
        let mut lease = pool::Span::try_new(len.get()).map_err(blocks::Error::Pool)?;
        for _ in 1..len.get() {
            lease
                .try_append(&[0])
                .map_err(blocks::Error::Write)?
                .commit();
        }
        lease
            .try_append(&[2])
            .map_err(blocks::Error::Write)?
            .commit();
        Ok(lease)
    }
}

pub const FIELDS: [Entry<'static>; 2] = [
    Entry::new(b"authorization", b"secret").with_index(Indexing::Never),
    Entry::new(b"x-generated", b"private").with_index(Indexing::Never),
];

const GROUP_ENTRIES: [field::Entry<'static, Application>; 2] = [
    field::Entry::new(
        literal!(Lower::try_header(FIELDS[0].name)),
        literal!(field::Value::try_bytes(FIELDS[0].value)),
    )
    .with_index(FIELDS[0].indexing),
    field::Entry::new(
        literal!(Lower::try_header(FIELDS[1].name)),
        literal!(field::Value::try_bytes(FIELDS[1].value)),
    )
    .with_index(FIELDS[1].indexing),
];

pub const GROUP: headers::Group<'static> = literal!(headers::Group::try_new(
    &GROUP_ENTRIES,
    b"authorization: secret\r\nx-generated: private\r\n",
));

pub const EMPTY: headers::Group<'static, ()> = literal!(headers::Group::try_new(&[], b""));

pub const MISMATCHES: [(
    Result<headers::Group<'static>, headers::Mismatch>,
    headers::Mismatch,
); 3] = [
    (
        headers::Group::try_new(&GROUP_ENTRIES, b"authorization: Secret"),
        headers::Mismatch {
            offset: 15,
            expected: Some(b's'),
            actual: Some(b'S'),
        },
    ),
    (
        headers::Group::try_new(&GROUP_ENTRIES, b"authorization: "),
        headers::Mismatch {
            offset: 15,
            expected: Some(b's'),
            actual: None,
        },
    ),
    (
        headers::Group::try_new(&[], b"!"),
        headers::Mismatch {
            offset: 0,
            expected: None,
            actual: Some(b'!'),
        },
    ),
];

pub struct Store<'a> {
    pub fields: &'a mut map::Fields,
}

impl<'field> field::Sink<'field> for &mut Store<'_> {
    type Error = map::Error;

    fn entry(self, entry: field::Entry<'field>) -> Result<Self, Self::Error> {
        self.fields.push_entry(entry.as_record())?;
        Ok(self)
    }

    fn encoded_with<E: field::Encode>(
        self,
        name: field::Lower<&'field [u8]>,
        value: E,
        indexing: Indexing,
    ) -> Result<Self, Self::Error> {
        let mut writer = self
            .fields
            .try_entry(name.as_bytes(), value.encoded_len(), indexing)?;
        value.try_write(&mut writer).map_err(map::Error::Write)?;
        writer.commit()?;
        Ok(self)
    }
}
