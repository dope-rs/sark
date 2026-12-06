use crate::{
    h1::head::request::trace::{self, Owned},
    request::span::Span,
};
use core::num::NonZero;
use o3::buffer::write::{Sink as _, consume};

pub(super) fn rewrite(owner: &mut Owned, parent: &trace::Parent) -> Result<Span, consume::Error> {
    const NAME: &[u8] = b"traceparent: ";
    const EMPTY: [u8; trace::Parent::HEADER_BYTES] = [0; trace::Parent::HEADER_BYTES];
    const _: () = assert!(NAME.len() + trace::Parent::BYTES + 2 == trace::Parent::HEADER_BYTES);
    let (start, end) = match owner.line {
        Some(line) => (line.start(), line.end()),
        None => {
            let start = owner.route.line.target.end() + 11;
            (start, start)
        }
    };
    let len = owner.route.source.len();
    let growth = trace::Parent::HEADER_BYTES.saturating_sub(end - start);
    consume::Error::check(owner.route.end.get() as usize + growth, u32::MAX as usize)?;
    let auth = owner.route.line.auth;
    let shifted = if auth.start() >= end {
        let start = auth.start() + growth;
        Some(NonZero::<u32>::MIN.saturating_add(start as u32))
    } else {
        None
    };
    owner.route.source.write_slice(&EMPTY[..growth])?;
    let stop = end + growth;
    let bytes = owner.route.source.as_mut();
    // SAFETY: The admitted head retains `start <= end <= len` in this owner.
    // `write_slice` adds `growth` bytes, so `stop == end + growth` keeps
    // the tail copy of `len - end` bytes inside the same owner.
    // `field` spans `stop - start >= HEADER_BYTES == NAME.len() + BYTES + 2`,
    // so `NAME`, the parent bytes, and the trailing CRLF all fit, and
    // `stop - start - 2` cannot underflow. The checked head end plus growth
    // bounds all shifted spans in `u32`; the grown `route.end` stays nonzero.
    unsafe {
        let ptr = bytes.as_mut_ptr();
        ptr.add(end).copy_to(ptr.add(stop), len - end);
        let field = bytes.get_unchecked_mut(start..stop);
        field
            .get_unchecked_mut(NAME.len() + trace::Parent::BYTES..stop - start - 2)
            .fill(b' ');
        field.get_unchecked_mut(..NAME.len()).copy_from_slice(NAME);
        field
            .get_unchecked_mut(NAME.len()..NAME.len() + trace::Parent::BYTES)
            .copy_from_slice(&parent.to_bytes());
        field
            .get_unchecked_mut(stop - start - 2..)
            .copy_from_slice(b"\r\n");
        if let Some(shifted) = shifted {
            owner.route.line.auth = auth.shifted_to(shifted);
        }
        owner.route.end = NonZero::new_unchecked(owner.route.end.get() + growth as u32);
    }
    let first = NonZero::<u32>::MIN.saturating_add(start as u32);
    Ok(Span::from_start((stop - start) as u32).shifted_to(first))
}
