use crate::session::MINIMUM;
use core::num::NonZero;
use o3::buffer::write;

use crate::wire::output::Headers;
use sark_http::payload::response::{Content, declared::Head};

pub(super) fn write<R>(
    head: Head<'_, R>,
    headers: Headers<'_>,
    out: write::raw::Slice<'_, &mut usize>,
) -> Option<usize> {
    let (status, prefix, body) = head.parts();
    if Content::new(headers.response.method(), status.as_u16()) != Content::Allowed {
        return None;
    }
    headers.write(prefix, body, out).ok()?;
    Some(body.len())
}

/// # Safety
/// `consumed` names the admitted nonempty request and the first response starts at `mark`.
pub(super) unsafe fn repeat(
    mut out: write::raw::Slice<'_, &mut usize>,
    mark: usize,
    bytes: &[u8],
    consumed: &mut usize,
    left: &mut u32,
) {
    // SAFETY: the caller admitted the complete request and wrote its nonempty response.
    let (prefix, mut incoming) = unsafe { bytes.split_at_unchecked(*consumed) };
    let width = unsafe { NonZero::new_unchecked(out.len() - mark) };
    let mut room = out.remaining();
    let mut repeated = 0u32;
    while repeated < *left && room >= MINIMUM && room >= width.get() {
        let Some(next) = incoming.strip_prefix(prefix) else {
            break;
        };
        repeated += 1;
        room -= width.get();
        incoming = next;
    }
    if let Some(count) = NonZero::new(repeated) {
        // SAFETY: the scan admitted exactly this many complete copies of the first response.
        unsafe { out.repeat(width, width.get() * count.get() as usize) };
        *left -= count.get();
        *consumed += *consumed * count.get() as usize;
    }
}
