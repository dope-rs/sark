use core::ops::Range;

use o3::buffer::pool;

use crate::field::metadata::{lower::tagged::Tagged, map::record};

pub(super) fn value<'a>(tag: &Tagged, lease: &'a pool::Span) -> (Range<usize>, record::View<'a>) {
    let bytes = lease.as_slice();
    let range = tag.value_at()..bytes.len();
    // SAFETY: begin published the prefix in this field's lease. It only grows until commit.
    let tail = unsafe { bytes.get_unchecked(range.clone()) };
    let field = record::View::new(
        record::Span::from_slice(&[]),
        record::Span::from_slice(tail),
    );
    (range, field.with_index(tag.indexing))
}
