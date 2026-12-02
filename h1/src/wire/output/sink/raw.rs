use core::num::NonZero;

use o3::buffer::write;

use crate::wire::head::Connection;

/// # Safety
/// The complete first declared response occupies `checkpoint..` in `out`.
/// `input[..consumed]` is its nonempty admitted request, disjoint from output.
pub unsafe fn repeat(
    connection: Connection,
    input: &[u8],
    consumed: usize,
    out: &mut write::raw::Slice<'_, &mut usize>,
    remaining: &mut u32,
    minimum: usize,
    checkpoint: usize,
) -> usize {
    if !matches!(connection, Connection::KeepAlive) {
        return 0;
    }
    // SAFETY: the caller admitted this exact nonempty prefix of the original input.
    let (prefix, mut incoming) = unsafe { input.split_at_unchecked(consumed) };
    // SAFETY: the successful complete response includes its nonempty HTTP version.
    let width = unsafe { NonZero::new_unchecked(out.len() - checkpoint) };
    let mut room = out.remaining();
    let mut repeated = 0u32;
    while repeated < *remaining && room >= minimum && room >= width.get() {
        let Some(next) = incoming.strip_prefix(prefix) else {
            break;
        };
        repeated += 1;
        room -= width.get();
        incoming = next;
    }
    let Some(count) = NonZero::new(repeated) else {
        return 0;
    };
    let total = width.get() * count.get() as usize;
    // SAFETY: the first wire is initialized and this bounded scan admitted total.
    unsafe { out.repeat(width, total) };
    *remaining -= count.get();
    consumed * count.get() as usize
}
