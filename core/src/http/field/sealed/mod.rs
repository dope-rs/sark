use std::borrow::Cow;

use o3::{alloc, buffer::storage::Str};

use crate::http::field::Error;

pub(super) mod lower;
pub(super) mod name;
pub(super) mod value;

const TOKEN: u128 = {
    let mut set = 0;
    let mut byte = 0;
    while byte < 128 {
        if Error::is_name_byte(byte) {
            set |= 1 << byte;
        }
        byte += 1;
    }
    set
};

const fn ascii<const SET: u128>(bytes: &[u8]) -> Result<&str, Error> {
    if bytes.is_empty() {
        return Err(Error::Empty);
    }
    match Str::try_ascii::<SET>(bytes) {
        Ok(text) => Ok(text),
        Err((index, byte)) => Err(Error::InvalidByte { index, byte }),
    }
}

fn try_own(value: Cow<'_, str>) -> Result<String, alloc::Exhausted> {
    match value {
        Cow::Borrowed(value) => alloc::Global.try_string(value),
        Cow::Owned(value) => Ok(value),
    }
}
