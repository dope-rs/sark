use crate::{
    field::metadata::map::record,
    payload::compress::dynamic::{hash, index, mode, table},
};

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
    pub fn get(self, name: &[u8], value: &[u8]) -> record::Match<usize> {
        let state = self.memory.state();
        let probe = state.hash.probe(record::Entry::new(name, value));
        let retained = state.entries.len();
        let exact = self.exact(probe, retained).min();
        let name = match exact {
            Some(index) => Some(index),
            None => self.needle(probe.needle(), retained).min(),
        };
        record::Match { exact, name }
    }

    pub(in crate::payload::compress::dynamic::table) fn exact(
        self,
        probe: hash::Probe<'_>,
        retained: usize,
    ) -> impl Iterator<Item = usize> {
        let field = probe.field();
        index::Search::new(self.memory, [field.name, field.value], retained)
            .matches(probe.digest().exact())
    }

    pub(in crate::payload::compress::dynamic::table) fn needle(
        self,
        needle: hash::Needle<'_>,
        retained: usize,
    ) -> impl Iterator<Item = usize> {
        index::Search::new(self.memory, [needle.name()], retained).matches(needle.hash())
    }
}

const _: () = {
    assert!(core::mem::size_of::<View<'static, mode::Direct>>() == core::mem::size_of::<usize>());
    assert!(core::mem::size_of::<View<'static, mode::Staged>>() == core::mem::size_of::<usize>());
};
