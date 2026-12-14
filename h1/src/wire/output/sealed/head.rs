use crate::wire::{
    output::{Grant, Header, Headers, Written, copied},
    response::{StatusLine, Writer, consts, sealed},
};
use o3::buffer::{
    self,
    pool::{self, owners},
    write::{Digits, Sink as _, consume},
};
use sark_core::http::{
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
use sark_core::life::response::Capture;

pub(super) const fn can_fit_short<P: PolicyOf, H: field::Source<Application>>(room: usize) -> bool {
    let Some(group) = H::GROUP else { return false };
    let prefix = StatusLine::MAX_LEN.saturating_add(group.wire().len());
    let tail = prefix.saturating_add(CONTENT_LENGTH.len() + 2 + consts::CRLF.len());
    sealed::max_extent::<P>(tail).saturating_add(99) <= room
}

pub(in crate::wire::output) fn grouped<
    P: PolicyOf,
    H: field::Source<Application>,
    const PAD: bool,
>(
    headers: &Headers<'_, P>,
    status: Code,
    _: &H,
    length: &Digits<false, PAD>,
    encoding: &[u8],
    out: &mut Header<'_>,
) -> Option<usize> {
    let group = const { H::GROUP }?;
    try_head(headers, status, group.wire(), length, encoding, b"", out).ok()?;
    Some(group.encodings())
}

pub(super) fn try_head<P: PolicyOf, const SHORT: bool, const PAD: bool>(
    headers: &Headers<'_, P>,
    status: Code,
    fields: &[u8],
    length: &Digits<SHORT, PAD>,
    encoding: &[u8],
    body: impl buffer::raw::Initializer,
    out: &mut Header<'_>,
) -> Result<(), consume::Error> {
    let (version, conn) = headers.response.wire();
    let digits = status.as_bytes();
    let line = StatusLine::new(&version, &status, &digits);
    let [policy, stamp, end] = sealed::tail::<P>(headers.value);
    let tail = [consts::CRLF, conn, policy, stamp, end];
    if let Some((digits, reason)) = line.reason {
        let [version, space, code, next, reason, end] = line.parts(digits, reason);
        length.try_frame(
            out,
            [
                version,
                space,
                code,
                next,
                reason,
                end,
                fields,
                encoding,
                CONTENT_LENGTH,
            ],
            tail,
            body,
        )
    } else {
        let before = [line.prefix, fields, encoding, CONTENT_LENGTH];
        if conn.is_empty() {
            length.try_frame(out, before, [consts::CRLF, policy, stamp, end], body)
        } else {
            length.try_frame(out, before, tail, body)
        }
    }
}

type Span = pool::Span<owners::Plain<crate::Slots>, pool::Owned, pool::Frozen>;

pub(super) fn compressed<const POLLED: bool>(
    out: &mut Writer<'_>,
    capture: &mut impl Capture<dispatch::Sync>,
    zipped: Frozen,
    read: usize,
) -> Option<Span> {
    copied::<POLLED>(capture, read, zipped.len(), evidence::Cause::Compressed);
    out.reborrow()
        .write_slice(zipped.as_ref())
        .is_err()
        .then_some(zipped.into_span())
}

pub(super) fn written<'d, N: Grant, I>(
    end: usize,
    native: N,
    body: Option<impl Into<N::Body>>,
) -> Written<'d, I, N> {
    match body {
        Some(body) => native.stage(body),
        None => Written::Inline(native, end),
    }
}
