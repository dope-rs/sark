use crate::h1::chunk::trailer::Append;
use o3::buffer;

pub(super) fn write(append: &mut Append<'_, '_>) {
    let plan = &mut append.0;
    let source = &mut plan.state.source;
    let start = source.len();
    let bytes = plan.bytes;
    // SAFETY: admission retained this exclusive owner with room for all bytes.
    // The completed scan admitted the final CRLF across both slices.
    unsafe {
        if bytes.len() > 2 {
            bytes
                .as_ptr()
                .copy_to_nonoverlapping(source.as_mut_ptr().add(start), bytes.len() - 2);
        }
        buffer::raw::Target::set_len(source, start + bytes.len() - 2);
    }
}
