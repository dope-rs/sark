use crate::h1::head::line::{Parts, Request};
use o3::buffer;
use std::borrow::Borrow;

pub(super) fn parts<S: buffer::raw::Source, P: Borrow<Parts>>(
    line: &Request<S, P>,
) -> (&[u8], &[u8]) {
    let target = line.target_span();
    let source = line.as_ref();
    // SAFETY: the admitted target follows the method and its space in this exact source.
    unsafe {
        (
            source.get_unchecked(..target.start() - 1),
            source.get_unchecked(target.start()..target.end()),
        )
    }
}

pub(super) fn query<S: buffer::raw::Source, P: Borrow<Parts>>(
    line: &Request<S, P>,
) -> Option<(&[u8], usize)> {
    let span = line.plan().query_span()?;
    // SAFETY: line retains the source that admitted this query span.
    Some((
        unsafe { line.as_ref().get_unchecked(span.start()..span.end()) },
        span.start(),
    ))
}

pub(super) fn prefix<S: buffer::raw::Source, P: Borrow<Parts>>(line: &Request<S, P>) -> &[u8] {
    // SAFETY: the line's parsed CRLF is inside the retained input.
    unsafe { line.as_ref().get_unchecked(..line.end()) }
}
