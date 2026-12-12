use crate::payload::compress::dynamic::{hash, mode, table};

#[derive(Clone, Copy)]
pub struct View<'a, M: mode::Kind> {
    memory: table::raw::Memory<'a, M>,
}

impl<'a, M: mode::Kind> View<'a, M> {
    pub(super) const fn new(memory: table::raw::Memory<'a, M>) -> Self {
        Self { memory }
    }
}

impl View<'_, mode::Direct> {
    pub(in crate::payload::compress::dynamic::table) fn exact(
        self,
        probe: hash::Probe<'_>,
        first: usize,
        retained: usize,
    ) -> Option<usize> {
        let field = probe.field();
        let [_, tag] = probe.digest().tags();
        self.memory
            .newest([field.name, field.value], tag, first, retained)
    }

    pub(in crate::payload::compress::dynamic::table) fn needle(
        self,
        needle: hash::Needle<'_>,
        first: usize,
        retained: usize,
    ) -> Option<usize> {
        self.memory
            .newest([needle.name()], needle.tag(), first, retained)
    }
}

const _: () = {
    assert!(core::mem::size_of::<View<'static, mode::Direct>>() == core::mem::size_of::<usize>());
    assert!(core::mem::size_of::<View<'static, mode::Staged>>() == core::mem::size_of::<usize>());
};
