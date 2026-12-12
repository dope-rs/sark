use crate::field::scan::Match;

pub(super) fn byte(found: Match<'_>) -> &u8 {
    // SAFETY: the matched byte is present in the retained immutable source.
    unsafe { found.bytes.get_unchecked(found.start()) }
}

pub(super) fn split<const AFTER: bool>(found: Match<'_>) -> (&[u8], &[u8]) {
    let at = found.end.get() - usize::from(!AFTER);
    // SAFETY: the matched byte and its exclusive end are in this retained source.
    unsafe { found.bytes.split_at_unchecked(at) }
}

pub(super) fn cut<const CLASS: u8>(bytes: &[u8]) -> (&[u8], &[u8]) {
    let at = super::first_stop::<CLASS>(bytes);
    // SAFETY: the scan stops inside the slice or at its exclusive end.
    unsafe { bytes.split_at_unchecked(at) }
}
