use crate::field::base64::decoder::View;

pub(super) fn read<const N: usize>(view: &View<'_>, at: usize) -> [u8; N] {
    // SAFETY: each full group or tail lies in the source admitted by Decoder.
    unsafe { view.bytes.as_ptr().add(at).cast::<[u8; N]>().read() }
}

pub(super) fn write<const N: usize>(view: &mut View<'_>, at: usize, bytes: [u8; N]) {
    // SAFETY: Decoder admitted the output, and each group is read before an overlapping write.
    unsafe {
        view.bytes
            .as_mut_ptr()
            .add(at)
            .cast::<[u8; N]>()
            .write(bytes)
    }
}
