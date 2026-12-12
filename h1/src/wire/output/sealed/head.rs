use crate::wire::{
    output::{
        self, Headers, copied,
        headers::GZIP,
        sealed::{Native, Written},
    },
    response::{StatusLine, Writer, consts, framing, sealed},
};
use core::{mem::MaybeUninit, ptr};
use dope::{
    core::driver::route::Identity,
    manifold::network::{
        conn::{egress::exec, setup},
        wire,
    },
    net::link::egress::data,
};
use o3::{
    buffer::{resident::bound, write::Sink as _},
    mem,
};
use sark_core::{life::response::Capture, manifold};
use sark_http::{
    field,
    h1::CONTENT_LENGTH,
    owner::evidence,
    payload::{
        compress::Frozen,
        response::{
            dispatch::{self, route::PolicyOf},
            headers::Application,
            status::Code,
        },
    },
};

pub(super) const fn can_fit_short<P: PolicyOf, H: field::Source<Application>>(room: usize) -> bool {
    let Some(group) = H::GROUP else { return false };
    let prefix = StatusLine::MAX_LEN.saturating_add(group.wire().len());
    let tail = prefix.saturating_add(CONTENT_LENGTH.len() + 2 + consts::CRLF.len());
    sealed::max_extent::<P>(tail).saturating_add(99) <= room
}

/// # Safety
/// When `ADMITTED`, the target must already fit the complete head and inline body.
pub(super) unsafe fn declared<
    P: PolicyOf,
    const ZIP: bool,
    const ADMITTED: bool,
    const SHORT: bool,
>(
    headers: &Headers<'_, P>,
    status: Code,
    fields: &[u8],
    length: &framing::Length<SHORT>,
    len: usize,
    spare: &mut [MaybeUninit<u8>],
) -> Option<(usize, bool)> {
    let (version, conn) = headers.response.wire();
    let digits = status.as_bytes();
    let line = StatusLine::new(&version, &status, &digits);
    let line_len = line.len();
    let prefix = line_len
        .saturating_add(fields.len())
        .saturating_add(const { if ZIP { GZIP.len() } else { 0 } });
    let tail = prefix.saturating_add(length.width());
    let width = sealed::extent::<P>(tail, conn.len());
    let inline = if ADMITTED {
        true
    } else if SHORT {
        let fits = matches!(width.checked_add(len), Some(total) if total <= spare.len());
        if !fits && width > spare.len() {
            return None;
        }
        fits
    } else {
        len <= spare.len().checked_sub(width)?
    };
    // SAFETY: admission covers the entire header and its disjoint pieces in wire order.
    unsafe {
        let header = spare.get_unchecked_mut(..width);
        let ptr = header.as_mut_ptr();
        put_fields::<ZIP>(&line, line_len, fields, ptr.cast());
        sealed::write_length(length, header.get_unchecked_mut(prefix..tail));
        sealed::put_tail::<P>(conn, headers.value, ptr.add(tail).cast());
    }
    Some((width, inline))
}

/// # Safety
/// The target has the exact width admitted for this declared padded head.
pub(super) unsafe fn write_padded<P: PolicyOf>(
    headers: &Headers<'_, P>,
    status: Code,
    fields: &[u8],
    length: framing::Padded,
    target: &mut [MaybeUninit<u8>],
) {
    let (version, conn) = headers.response.wire();
    let digits = status.as_bytes();
    let line = StatusLine::new(&version, &status, &digits);
    let len = line.len();
    let prefix = len + fields.len();
    let ptr = target.as_mut_ptr().cast::<u8>();
    // SAFETY: the admitted head contains these pieces in wire order.
    unsafe {
        put_fields::<false>(&line, len, fields, ptr);
        sealed::write_padded(length, ptr.add(prefix));
        sealed::put_tail::<P>(
            conn,
            headers.value,
            ptr.add(prefix + framing::Padded::WIRE_LEN),
        );
    }
}

/// # Safety
/// The target admits the status line and every field in order.
unsafe fn put_fields<const ZIP: bool>(
    line: &StatusLine<'_>,
    len: usize,
    fields: &[u8],
    to: *mut u8,
) {
    use o3::buffer::raw::IteratorExt as _;
    // SAFETY: the admitted prefix fits both disjoint pieces.
    unsafe {
        if let Some((digits, reason)) = line.reason {
            line.parts(digits, reason).copy_to(to);
        } else {
            ptr::copy_nonoverlapping(line.prefix.as_ptr(), to, len);
        }
        let to = to.add(len);
        ptr::copy_nonoverlapping(fields.as_ptr(), to, fields.len());
        if ZIP {
            ptr::copy_nonoverlapping(GZIP.as_ptr(), to.add(fields.len()), GZIP.len());
        }
    }
}

pub(super) fn compressed<const POLLED: bool>(
    out: &mut Writer<'_>,
    capture: &mut impl Capture<dispatch::Sync>,
    zipped: Frozen,
    read: usize,
) -> Option<Frozen> {
    copied::<POLLED>(capture, read, zipped.len(), evidence::Cause::Compressed);
    out.reborrow()
        .write_slice(zipped.as_ref())
        .is_err()
        .then_some(zipped)
}

pub(super) fn written<'out, 'turn, 'a, 'w, 'd: 'a + 'w, ID, W, P, K, M, G, I, N: setup::Native<'d>>(
    native: &'out mut Native<'turn, 'a, 'w, 'd, ID, W, P, K, M, G, N>,
    body: Option<impl mem::raw::Convert<manifold::Content<'d, P>>>,
) -> Written<'out, 'turn, 'a, 'w, 'd, ID, W, P, K, M, G, N, I>
where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    P: data::raw::Payload<'d>,
    K: Copy + 'd,
    M: exec::Mode,
    G: bound::Bound,
{
    match body {
        Some(body) => output::raw::Written::External(native.stage_body(body)),
        None => output::raw::Written::Inline,
    }
}
