use o3::buffer::write::{self, Commit};

pub(super) fn replace(mut target: write::raw::Spare<'_>, message: &impl prost::Message) {
    // SAFETY: BufMut writes or advances over initialized bytes in this exclusive suffix.
    let (count, mut rest) = unsafe { target.spare_parts() };
    let capacity = rest.len();
    message.encode_raw(&mut rest);
    *count += (capacity - rest.len()) as u32;
    Commit::commit(target);
}
