use crate::run;
use dope::{timer, wake};
use dope_fiber::place;
use dope_manifold::keep;
use sark::reply;
use std::{ops, pin};

/// a page and how its value is written
pub trait Route: place::Make + Sized {
    fn send<'l, C: reply::Carrier>(value: Self::Output<'l>, out: reply::Out<'_, C>) -> reply::Sent
    where
        Self: 'l;

    /// the page is called: its place is in use only if it waits
    #[inline(always)]
    fn call<'d, 'o, A, C, const N: usize>(
        (slot, input): (pin::Pin<&mut place::Cell<'d, Self, N>>, Self::Input),
        host: &mut crate::Host<'d, A>,
        (asks, used): (&mut A::Asks<'d>, &mut keep::Use),
        (now, wake): (timer::Tick, wake::Wake<'d>),
        out: reply::Out<'o, C>,
    ) -> ops::ControlFlow<timer::Due, reply::Sent>
    where
        Self: 'd,
        A: run::Server,
        C: reply::Carrier,
    {
        use crate::page::end::End;
        use dope_manifold::io::Gone;
        use sark::reply::Load;
        use std::task::Poll;
        let mut wire = Gone::<Load>::new(now, wake);
        let end = End(out);
        match host.turn(asks, used, &mut wire, |turn| slot.first(input, turn, end)) {
            (Poll::Ready(sent), _) => ops::ControlFlow::Continue(sent),
            (Poll::Pending, rest) => {
                if *used == keep::Use::Blank {
                    *used = keep::Use::Live;
                }
                ops::ControlFlow::Break(rest.due)
            }
        }
    }
}
