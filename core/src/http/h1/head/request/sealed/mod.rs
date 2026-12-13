pub(super) mod route;

use crate::http::h1::head::request::{Route, offers, pool};
use o3::buffer::pool::borrowed::Tag;
use std::{num::NonZero, ops::Range, str};

fn bytes(source: &[u8], range: Range<usize>) -> &[u8] {
    unsafe { source.get_unchecked(range) }
}

fn text(source: &[u8], range: Range<usize>) -> &str {
    // SAFETY: the admitted head only selected text ranges from this source.
    unsafe { str::from_utf8_unchecked(bytes(source, range)) }
}

fn fields(source: &[u8], end: usize, head: usize) -> &[u8] {
    bytes(source, end + 11..head - 2)
}

pub(super) fn upgrade(route: Route<&[u8]>) -> Option<(&[u8], NonZero<u32>)> {
    let bound = route.offers?;
    let head = route.end.get() as usize;
    Some((fields(route.source, route.line.target.end(), head), bound))
}

pub(super) fn parts<'a>(meta: &'a pool::Meta<'_>) -> (&'a str, &'a str) {
    let ([method, end, head], _, source) = meta.0.parts();
    let method = usize::from(method);
    let start = method + usize::from(head != 0);
    (
        text(source, 0..method),
        text(source, start..usize::from(end)),
    )
}

pub(super) fn offers<'a>(meta: &'a pool::Meta<'_>) -> Option<offers::View<'a, ()>> {
    let ([_, end, head], tag, source) = meta.0.parts();
    if tag != Tag::Third {
        return None;
    }
    let end = usize::from(end);
    let section = if head == 0 {
        offers::Source::Compact(bytes(source, end..source.len()))
    } else {
        offers::Source::Head(fields(source, end, usize::from(head)))
    };
    Some(section.into())
}
