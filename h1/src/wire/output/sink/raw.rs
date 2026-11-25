use core::{num::NonZero, ptr};

use o3::buffer::{raw, write::Slice};
use sark_http::payload::response::declared;

use crate::{
    route::PolicyOf,
    server::date::Clock,
    wire::{head::Connection, response::Context},
    Input,
};

/// # Safety
/// The first declared response occupies `checkpoint..` in `out`.
/// `head`, `response` and `R::POLICY` describe that same response.
/// `input[..consumed]` is its nonempty admitted request, disjoint from output.
pub unsafe fn repeat<R: PolicyOf, V>(
    clock: &Clock,
    response: Context,
    head: &declared::Head<V>,
    input: &Input<'_>,
    consumed: usize,
    rest: &mut Input<'_>,
    out: &mut Slice<'_, &mut usize>,
    remaining: &mut u32,
    minimum: usize,
    checkpoint: usize,
) {
    if !matches!(response.connection(), Connection::KeepAlive) {
        return;
    }
    // SAFETY: this exact prefix was admitted before its response completed.
    let prefix = unsafe {
        core::slice::from_raw_parts(input.as_slice().as_ptr(), consumed)
    };
    let width = out.len() - checkpoint;
    let mut room = out.remaining();
    let mut repeated = 0u32;
    let mut incoming = rest.as_slice();
    while repeated < *remaining && room >= minimum && room >= width {
        let Some(next) = incoming.strip_prefix(prefix) else { break; };
        repeated += 1;
        room -= width;
        incoming = next;
    }
    let Some(count) = NonZero::new(repeated) else { return; };
    let date = clock.load();
    let (_, prefix, body) = head.parts();
    let parts = super::Headers {
        value: &date,
        dated: R::POLICY.date,
        server: R::POLICY.server,
        response,
    }.declared(prefix, body);
    let total = width * count.get() as usize;
    // SAFETY: the bounded scan admitted total bytes in this unchanged suffix.
    let (len, spare) = unsafe { out.spare_parts() };
    let target = spare.as_mut_ptr().cast::<u8>();
    let mut offset = 0;
    for part in parts {
        if !part.is_empty() {
            // SAFETY: parts retain the first response width and disjoint sources.
            unsafe { raw::copy_slices([part], target.add(offset)) };
        }
        offset += part.len();
    }
    let mut written = offset;
    while written < total {
        let count = written.min(total - written);
        // SAFETY: initialized prefix and unwritten suffix are disjoint.
        unsafe { ptr::copy_nonoverlapping(target, target.add(written), count) };
        written += count;
    }
    *len += total;
    rest.consume_max(consumed * count.get() as usize);
    *remaining -= count.get();
}
