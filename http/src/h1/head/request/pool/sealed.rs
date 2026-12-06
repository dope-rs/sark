use crate::h1::head::request::{
    offers,
    pool::{Buf, Layout, Meta},
};
use crate::h1::switch;
use core::str;

pub(super) fn wire<'a>(buf: &'a Buf<'_>) -> (&'a [u8], &'a [u8]) {
    // SAFETY: Open initialized the prefix, and Buf only appends.
    unsafe { buf.bytes.as_slice().split_at_unchecked(Layout::BYTES) }
}

pub(super) fn write(buf: &mut Buf<'_>, layout: Layout) {
    // SAFETY: every Buf has its reserved layout prefix.
    unsafe { buf.bytes.as_mut_slice().get_unchecked_mut(..Layout::BYTES) }
        .copy_from_slice(&layout.encode());
}

pub(super) fn layout(meta: &Meta<'_>) -> Layout {
    // SAFETY: both private constructors write one valid native-endian Layout.
    unsafe { wire(&meta.buf).0.as_ptr().cast::<Layout>().read_unaligned() }
}

pub(super) fn parts<'a>(meta: &'a Meta<'_>) -> (&'a str, &'a str) {
    let layout = layout(meta);
    let data = meta.buf.as_ref();
    let method = usize::from(layout.method);
    let target = method + usize::from(layout.head != 0);
    // SAFETY: both constructors bind their method and target to this exact lease;
    // both spans retain the native parser's ASCII/UTF-8 admission.
    unsafe {
        (
            str::from_utf8_unchecked(data.get_unchecked(..method)),
            str::from_utf8_unchecked(data.get_unchecked(target..usize::from(layout.end))),
        )
    }
}

pub(super) fn offers<'a>(meta: &'a Meta<'_>) -> Option<offers::View<'a, ()>> {
    let layout = layout(meta);
    if !matches!(layout.intent, switch::Intent::Upgrade) {
        return None;
    }
    let data = meta.buf.as_ref();
    let end = usize::from(layout.end);
    // SAFETY: the layout was read from the same immutable Meta; a compact
    // copy stores validated offers after its target, a full input stores admitted fields.
    let source = unsafe {
        if layout.head == 0 {
            offers::Source::Compact(data.get_unchecked(end..))
        } else {
            offers::Source::Head(data.get_unchecked(end + 11..usize::from(layout.head) - 2))
        }
    };
    Some(source.into())
}
