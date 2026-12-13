use crate::wire::response::{Context, consts};
use o3::buffer::write;
use sark_core::http::{
    field::date::{Stamp, Value},
    payload::response::dispatch::route::PolicyOf,
};

pub(super) fn append<P: PolicyOf>(
    ctx: Context,
    prefix: &[u8],
    body: &[u8],
    date: <P::Stamp as Value>::Bytes<'_>,
    mut out: write::raw::Slice<'_, &mut usize>,
) -> Option<usize> {
    use write::Sink as _;

    let (version, conn) = ctx.wire();
    let [policy, stamp, end] = tail::<P>(date);
    out.write_slices([version.as_bytes(), prefix, conn, policy, stamp, end, body])
        .ok()?;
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

pub(in crate::wire) fn tail<P: PolicyOf>(date: <P::Stamp as Value>::Bytes<'_>) -> [&[u8]; 3] {
    let (prefix, len) = const { &consts::tail_prefix(&P::POLICY, P::Stamp::PRESENT) };
    let (stamp, end): (&[u8], &[u8]) = match P::Stamp::bytes(date) {
        Some(stamp) => (stamp, b"\r\n\r\n"),
        None => (&[], consts::CRLF),
    };
    [&prefix[..*len], stamp, end]
}
