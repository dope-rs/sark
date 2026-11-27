use crate::body::admit;

pub(in crate::body) struct Advance<'a, P = admit::Open, B: admit::Extent = usize> {
    pub(super) track: &'a mut admit::Track<P, B>,
    pub(super) next: usize,
}

impl<P, B: admit::Extent> Advance<'_, P, B> {
    pub(in crate::body) fn commit(self) {
        self.track.len = self.next;
    }
}

const _: () = assert!(core::mem::size_of::<Advance<'_>>() == 2 * core::mem::size_of::<usize>());
