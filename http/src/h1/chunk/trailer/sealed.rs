use crate::h1::chunk::trailer::{Append, Cursor};
use o3::buffer;

pub(super) fn complete(append: &mut Append<'_, '_>) {
    // SAFETY: the completed scan admitted the terminating CRLF.
    unsafe { write::<2, _>(append) };
}

pub(super) fn partial(append: &mut Append<'_, '_, Cursor>) {
    // SAFETY: the admitted prefix is appended in full.
    unsafe { write::<0, _>(append) };
}

/// # Safety
/// `TRIM` excludes only the admitted terminating CRLF, if present.
unsafe fn write<const TRIM: usize, P>(append: &mut Append<'_, '_, P>) {
    let plan = &mut append.0;
    let source = &mut plan.state.source;
    let start = source.len();
    let bytes = plan.bytes;
    // SAFETY: admission retained this exclusive owner with room for all bytes.
    // A completed scan admitted the final CRLF across both slices.
    unsafe {
        if bytes.len() > TRIM {
            bytes
                .as_ptr()
                .copy_to_nonoverlapping(source.as_mut_ptr().add(start), bytes.len() - TRIM);
        }
        buffer::raw::Target::set_len(source, start + bytes.len() - TRIM);
    }
}
