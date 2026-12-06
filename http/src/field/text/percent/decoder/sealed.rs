use core::ptr;

use crate::field::text::percent::decoder::Decoder;

pub(super) fn rest<'a>(decoder: &'a Decoder<'_>) -> &'a [u8] {
    // SAFETY: only an admitted token or scanned literal advances the read cursor.
    unsafe { decoder.bytes.get_unchecked(decoder.read..) }
}

pub(super) fn copy(decoder: &mut Decoder<'_>, len: usize) {
    if decoder.read != decoder.written {
        // SAFETY: the literal fits the unread suffix; its destination may overlap
        // and always starts at or before that suffix.
        unsafe {
            let bytes = decoder.bytes.as_mut_ptr();
            ptr::copy(bytes.add(decoder.read), bytes.add(decoder.written), len);
        }
    }
    decoder.read += len;
    decoder.written += len;
}

pub(super) fn write(decoder: &mut Decoder<'_>, bytes: &[u8]) {
    // SAFETY: each emitted byte consumes at least one input byte. The source is
    // a disjoint local scalar or a static sequence of replacement bytes.
    unsafe {
        ptr::copy_nonoverlapping(
            bytes.as_ptr(),
            decoder.bytes.as_mut_ptr().add(decoder.written),
            bytes.len(),
        );
    }
    decoder.written += bytes.len();
}
