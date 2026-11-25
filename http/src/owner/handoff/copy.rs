use o3::buffer::write::{Sink as _, Slice};

pub(crate) fn into<L: std::borrow::BorrowMut<usize>>(
    out: &mut Slice<'_, L>,
    bytes: &[u8],
) -> Option<usize> {
    out.write_slice(bytes).ok()?;
    Some(bytes.len())
}
