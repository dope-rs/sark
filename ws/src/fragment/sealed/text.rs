use std::{mem, str};

use crate::fragment::{Buffer, PrepareError, Utf8, sealed::Append};

pub(in crate::fragment) struct Text<'state, 'payload>(Append<'state, 'payload>);

impl<'state, 'payload> Text<'state, 'payload> {
    pub(in crate::fragment) fn try_new(
        buffer: &'state mut Buffer,
        tail: &'payload [u8],
    ) -> Result<Self, PrepareError> {
        validate_pair(&buffer.payload, tail).map_err(PrepareError::Text)?;
        Append::try_new(buffer, tail)
            .map(Self)
            .map_err(PrepareError::Allocation)
    }

    pub(in crate::fragment) fn commit(self) -> String {
        // SAFETY: construction proves the joint UTF-8 and keeps both original
        // borrows until joining. No intervening mutation can change the bytes.
        unsafe { String::from_utf8_unchecked(self.0.join()) }
    }
}

fn validate_pair(first: &[u8], second: &[u8]) -> Result<(), Utf8> {
    let base = match str::from_utf8(first) {
        Ok(_) => return Utf8::check(second, first.len()),
        Err(error) if error.error_len().is_some() => return Err(Utf8::from(error)),
        Err(error) => error.valid_up_to(),
    };
    // SAFETY: an incomplete scalar leaves 1..3 bytes, fewer than its width (at most four).
    let (rest, start) = unsafe {
        let tail = first.get_unchecked(base..);
        let needed = (tail.get_unchecked(0).leading_ones() as usize - tail.len()).min(second.len());
        let (more, rest) = second.split_at_unchecked(needed);
        let mut unit = [mem::MaybeUninit::uninit(); 4];
        let joined = unit.get_unchecked_mut(..tail.len() + needed);
        let (left, right) = joined.split_at_mut_unchecked(tail.len());
        left.write_copy_of_slice(tail);
        right.write_copy_of_slice(more);
        Utf8::check(joined.assume_init_ref(), base)?;
        (rest, first.len() + needed)
    };
    Utf8::check(rest, start)
}
