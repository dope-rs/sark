use crate::payload::compress::dynamic;
use dynamic::{mode, table};

use crate::field::metadata::{
    block::{self, table::Entry},
    hpack::{decode, statics},
};

pub(in crate::field::metadata::hpack::decode) fn get<'a>(
    dynamic: &'a table::Table<mode::Staged>,
    index: usize,
) -> Result<(block::Named<'a>, block::Valued<'a>), decode::Error> {
    if index < statics::FIRST_DYNAMIC {
        statics::TABLE.get(index).map(Entry::field)
    } else {
        dynamic
            .field(index - statics::FIRST_DYNAMIC)
            .map(|field| (field.name(), field.valued()))
    }
    .ok_or(decode::Error::BadIndex)
}
