use crate::{
    inbound::{Admission, ClientPeer},
    server::sources::Selection,
};

pub(super) fn retained<'s, 'w>(
    selected: Selection<'s, &'w mut [u8]>,
) -> (Admission<'s, ClientPeer>, &'w mut [u8], &'w mut [u8]) {
    let Selection { source, frame } = selected;
    let span = frame.range();
    // SAFETY: admission checked this whole frame against this unchanged exclusive input.
    unsafe {
        let (wire, tail) = source.split_at_mut_unchecked(span.end);
        (frame, wire.get_unchecked_mut(span.start..), tail)
    }
}

pub(super) fn borrowed<'s, 'w>(
    selected: Selection<'s, &'w [u8]>,
) -> (Admission<'s, ClientPeer>, &'w [u8], &'w [u8]) {
    let Selection { source, frame } = selected;
    let span = frame.range();
    // SAFETY: admission checked this whole frame against this exact immutable input.
    unsafe {
        let (wire, tail) = source.split_at_unchecked(span.end);
        (frame, wire.get_unchecked(span.start..), tail)
    }
}
