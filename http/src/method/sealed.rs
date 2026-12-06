use core::str;

use crate::method::Kind;

pub(super) fn text(kind: &Kind) -> &str {
    let bytes = match kind {
        Kind::Known(known) => return known.as_str(),
        Kind::Trace => return "TRACE",
        Kind::Query => return "QUERY",
        Kind::Inline(short) => short.as_ref(),
        Kind::Owned(long) => long.as_ref(),
    };
    // SAFETY: both private extension variants retain exactly the admitted ASCII token.
    unsafe { str::from_utf8_unchecked(bytes) }
}
