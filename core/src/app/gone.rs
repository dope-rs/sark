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

    pub fn turn<'d, A, I>(
        self,
        (host, work): (&mut A::Host, &mut A::Work),
        io: &I,
        pen: reply::Pen<'_, impl reply::Plan>,
    ) -> Option<timer::Due>
    where
        A: crate::App<'d>,
        I: io::Io<'d>,
    {
        use crate::reply::Load;
        use std::ops::ControlFlow;
        let now = io.now();
        let mut wire = dope_manifold::io::Gone::<Load>::new(now, io.wake());
        match A::poll(host, work, &mut wire, pen) {
            ControlFlow::Break(Some(due)) if !self.0.is_past(now) => Some(self.0.min(due)),
            _ => None,
        }
    }
}
