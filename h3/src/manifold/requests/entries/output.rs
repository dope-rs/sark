use sark_core::manifold::task::app;

use crate::manifold::requests::{
    Id,
    duplex::{self, work},
    entries::{self, live::raw},
};

impl<'a, 'd, A: app::Runtime<'d>, M: dope_quic::stream::release::Mode>
    raw::Selected<'a, 'd, A, M, (Id, *mut duplex::State<'d, A::Duplex>)>
{
    pub(in crate::manifold) fn with_duplex<R>(
        self,
        run: impl for<'turn> FnOnce(work::Work<'turn, 'd, A::Duplex>) -> duplex::Next<R>,
    ) -> R {
        let (live, next) = self.poll(run);
        let mut slot = live.entry;
        match next {
            duplex::Next::Idle(out) => {
                slot.idle();
                out
            }
            duplex::Next::Ready(out) => {
                slot.ready().rotate();
                out
            }
            duplex::Next::Blocked(out) => {
                slot.block();
                out
            }
            duplex::Next::Finished(out) => {
                slot.get_mut().entry = entries::Entry::Stopped;
                slot.remove();
                out
            }
        }
    }
}
