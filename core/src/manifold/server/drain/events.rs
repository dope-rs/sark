use dope_core::driver::schedule::app;

use crate::manifold::server::{self, Event, drain, drain::Progress};

#[doc(hidden)]
pub struct Events<'turn, 'd> {
    work: app::Work<'turn, 'd>,
    progress: Progress,
}

impl<'turn, 'd> Events<'turn, 'd> {
    pub fn new(work: app::Work<'turn, 'd>) -> Self {
        Self {
            work,
            progress: Progress::default(),
        }
    }

    pub fn permit(&mut self) -> Option<app::Permit<'turn, 'd>> {
        match self.work.permit() {
            Some(permit) => {
                self.progress.record();
                Some(permit)
            }
            None => {
                self.progress.exhaust();
                None
            }
        }
    }

    pub fn next<'source, C: server::Connection<'source>>(&mut self, conn: &mut C) -> Option<Event<'source, C>> {
        let ready = conn.ready()?;
        let _permit = self.permit()?;
        Some(drain::Ready::take(ready))
    }

    pub fn finish(self) -> Progress {
        self.progress
    }
}

const _: () = {
    assert!(core::mem::size_of::<Events<'static, 'static>>() == 2 * core::mem::size_of::<usize>());
    assert!(core::mem::align_of::<Events<'static, 'static>>() == core::mem::align_of::<usize>());
};
