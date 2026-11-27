use core::num::NonZero;

use o3::buffer::write::Slice;

use crate::{wire::head::Connection, Input};

/// # Safety
/// The complete first declared response occupies `checkpoint..` in `out`.
/// `input[..consumed]` is its nonempty admitted request, disjoint from output.
pub unsafe fn repeat(
    connection: Connection,
    input: &Input<'_>,
    consumed: usize,
    rest: &mut Input<'_>,
    out: &mut Slice<'_, &mut usize>,
    remaining: &mut u32,
    minimum: usize,
    checkpoint: usize,
) {
    if !matches!(connection, Connection::KeepAlive) {
        return;
    }
    // SAFETY: this exact prefix was admitted before its response completed.
    let prefix = unsafe {
        core::slice::from_raw_parts(input.as_slice().as_ptr(), consumed)
    };
    // SAFETY: the successful complete response includes its nonempty HTTP version.
    let width = unsafe { NonZero::new_unchecked(out.len() - checkpoint) };
    let mut room = out.remaining();
    let mut repeated = 0u32;
    let mut incoming = rest.as_slice();
    while repeated < *remaining && room >= minimum && room >= width.get() {
        let Some(next) = incoming.strip_prefix(prefix) else { break; };
        repeated += 1;
        room -= width.get();
        incoming = next;
    }
    let Some(count) = NonZero::new(repeated) else { return; };
    let total = width.get() * count.get() as usize;
    // SAFETY: the first wire is initialized and this bounded scan admitted total.
    unsafe { out.repeat(width, total) };
    rest.consume_max(consumed * count.get() as usize);
    *remaining -= count.get();
}
