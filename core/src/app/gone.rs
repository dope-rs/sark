use crate::reply;
use dope::timer;
use dope_manifold::io;

/// a page whose peer is gone, and until when it may go on
#[derive(Clone, Copy)]
pub struct Gone(timer::Due);

impl Gone {
    pub fn new<'d, A: crate::App<'d>, T: io::Pace>(
        host: &mut A::Host,
        work: &mut A::Work,
    ) -> Option<Self> {
        use dope::timer::Tick;
        A::is_out(host, work).then(|| Self(Tick::now().after(T::WAIT)))
    }

    pub fn turn<'d, A: crate::App<'d>>(
        self,
        (host, work): (&mut A::Host, &mut A::Work),
        seen: io::Seen<'_, 'd>,
        pen: reply::Pen<'_, impl reply::Plan>,
    ) -> Option<timer::Due> {
        use crate::{Seat, reply::Out};
        use dope::queue::Space;
        use std::ops::ControlFlow;
        let mut end = 0;
        let out = Out::new(pen, Space::new(&mut [], &mut end));
        let seat = Seat {
            work,
            now: seen.now,
            wake: seen.wake(),
        };
        match A::poll(host, seat, out) {
            ControlFlow::Break(Some(due)) if !self.0.is_past(seen.now) => Some(self.0.min(due)),
            _ => None,
        }
    }
}
