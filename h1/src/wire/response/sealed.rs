use crate::wire::response::{
    Context, consts,
    framing::{Length, Padded, WIDTH},
};
use o3::buffer::{self, write, write::consume};
use sark_http::payload::response::dispatch::route::PolicyOf;
use sark_http::{
    field::date::{Stamp, Value},
    h1::CONTENT_LENGTH,
};
use std::{mem::MaybeUninit, slice};

pub(super) fn append<P: PolicyOf>(
    ctx: Context,
    prefix: &[u8],
    body: &[u8],
    date: <P::Stamp as Value>::Bytes<'_>,
    mut out: write::raw::Slice<'_, &mut usize>,
) -> Option<usize> {
    use buffer::raw::IteratorExt as _;

    let (version, conn) = ctx.wire();
    let version = version.as_bytes();
    let tail = version.len().saturating_add(prefix.len());
    let width = extent::<P>(tail, conn.len());
    let total = width.saturating_add(body.len());
    // SAFETY: only initialized bytes advance the original count.
    let (used, spare) = unsafe { out.spare_parts() };
    let ptr = spare.get_mut(..total)?.as_mut_ptr().cast::<u8>();
    let end = *used + total;
    // SAFETY: whole-response admission covers each disjoint part in wire order.
    unsafe {
        put_prefix(version, prefix, ptr);
        put_tail::<P>(conn, date, ptr.add(tail));
        [body].copy_to(ptr.add(width));
    }
    *used = end;
    Some(body.len())
}

pub(in crate::wire) const fn extent<P: PolicyOf>(tail: usize, conn: usize) -> usize {
    let (_, prefix) = const { consts::tail_prefix(&P::POLICY, P::Stamp::PRESENT) };
    let date = if const { P::Stamp::PRESENT } {
        Stamp::LEN + consts::CRLF.len()
    } else {
        0
    };
    tail.saturating_add(conn + prefix + date + consts::CRLF.len())
}

pub(in crate::wire) const fn max_extent<P: PolicyOf>(tail: usize) -> usize {
    let keep = consts::KEEP_ALIVE.len();
    let close = consts::CLOSE.len();
    extent::<P>(tail, if keep > close { keep } else { close })
}

/// # Safety
/// The disjoint target admits both pieces in order.
pub(in crate::wire) unsafe fn put_prefix(line: &[u8], fields: &[u8], target: *mut u8) {
    use buffer::raw::IteratorExt as _;
    // SAFETY: the admitted span covers both pieces.
    unsafe { [line, fields].copy_to(target) };
}

/// # Safety
/// The disjoint target fits the persistence and policy fields, Date and delimiter.
pub(in crate::wire) unsafe fn put_tail<P: PolicyOf>(
    conn: &[u8],
    date: <P::Stamp as Value>::Bytes<'_>,
    target: *mut u8,
) {
    use buffer::raw::IteratorExt as _;
    let (prefix, len) = const { &consts::tail_prefix(&P::POLICY, P::Stamp::PRESENT) };
    let (stamp, end): (&[u8], &[u8]) = match P::Stamp::bytes(date) {
        Some(stamp) => (stamp, b"\r\n\r\n"),
        None => (&[], consts::CRLF),
    };
    // SAFETY: the measured tail fits this disjoint target in wire order.
    unsafe {
        if !conn.is_empty() {
            [conn].copy_to(target);
        }
        [&prefix[..*len], stamp, end].copy_to(target.add(conn.len()));
    }
}

pub(super) fn put_length<const SHORT: bool>(
    out: &mut write::raw::Slice<'_, &mut usize>,
    length: &Length<SHORT>,
) -> Result<(), consume::Error> {
    let width = length.width();
    // SAFETY: progress advances only over an initialized suffix.
    let (used, room) = unsafe { out.spare_parts() };
    consume::Error::check(width, room.len())?;
    // SAFETY: the capacity check admits the complete field.
    unsafe { write_length(length, room.get_unchecked_mut(..width)) };
    *used += width;
    Ok(())
}

/// # Safety
/// The disjoint target spans the name, exact decimal width and delimiter.
pub(in crate::wire) unsafe fn write_length<const SHORT: bool>(
    length: &Length<SHORT>,
    target: &mut [MaybeUninit<u8>],
) {
    use buffer::raw::Initializer as _;
    let width = length.0.width();
    // SAFETY: the admitted field covers the name, digits and delimiter.
    unsafe {
        let digits = length_digits(target.as_mut_ptr().cast(), width);
        length
            .0
            .digits()
            .initialize(slice::from_raw_parts_mut(digits.cast(), width));
    }
}

/// # Safety
/// The target contains the complete admitted padded length field.
pub(in crate::wire) unsafe fn write_padded(length: Padded, target: *mut u8) {
    // SAFETY: admission includes the entire fixed-width digit range.
    length.digits(unsafe { &mut *length_digits(target, WIDTH).cast() });
}

/// # Safety
/// The exclusive target fits the name, `width` digits and delimiter.
unsafe fn length_digits(target: *mut u8, width: usize) -> *mut u8 {
    use buffer::raw::IteratorExt as _;
    // SAFETY: the caller admits both disjoint fixed fields and the digit range.
    unsafe {
        [CONTENT_LENGTH].copy_to(target);
        let digits = target.add(CONTENT_LENGTH.len());
        [consts::CRLF].copy_to(digits.add(width));
        digits
    }
}
