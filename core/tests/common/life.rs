use std::fmt;

use sark_core::life::{self, audit};

/// Counts lifecycle callbacks without retaining their connection or stream owners.
pub struct Events {
    pub events: usize,
    pub audits: usize,
}

impl<C: Copy, S: Copy> life::Observer<C, S> for Events {
    fn observe(&mut self, _: life::Event<C, S>) {
        self.events += 1;
    }
    fn diagnostic<E: fmt::Debug>(&mut self, cause: &E) {
        eprintln!("lifecycle diagnostic: {cause:?}");
    }

    fn audit(&mut self, _: C, _: audit::Snapshot) {
        self.audits += 1;
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct NativeStream(pub u32);
