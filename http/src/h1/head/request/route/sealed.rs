use crate::{h1::head::request::Route, request::span::Span};
use core::str;

pub(super) fn split(route: Route<&[u8]>) -> (&[u8], &[u8]) {
    // SAFETY: the admitted head and its immutable owner have the same wire end.
    unsafe { route.source.split_at_unchecked(route.end.get() as usize) }
}

pub(super) fn names(route: Route<&[u8]>) -> (&str, &str, &str) {
    // SAFETY: these are this route's own method, target, and authority.
    unsafe {
        (
            text(route.source, Span::from_start(route.line.method_end())),
            text(route.source, Span::from_target(route.line.target)),
            text(route.source, route.line.auth),
        )
    }
}

pub(super) fn path(route: Route<&[u8]>) -> Option<&str> {
    let span = route.line.route?;
    // SAFETY: the route retained this parser-admitted path in its own source.
    Some(unsafe { text(route.source, span) })
}

unsafe fn text(source: &[u8], span: Span) -> &str {
    // SAFETY: the caller selected a validated text range from this source.
    unsafe { str::from_utf8_unchecked(source.get_unchecked(span.start()..span.end())) }
}
