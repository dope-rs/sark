use crate::{
    disk,
    page::{self, outs},
    run,
};
use dope::{timer, wake};
use dope_manifold::{io, keep};
use sark::reply;
use std::{ops, pin, task};

type Seat<'d, A, J> = (keep::Still<J>, <A as run::Server>::Asks<'d>);
type Work<'d, A, J> = (Seat<'d, A, J>, <A as run::Server>::Access);

/// the place of a request: a page of the application, or the file it answered with
pub trait Job: page::Polls + Default {
    fn pump(pump: page::Pump) -> Self;

    /// what an answer leaves behind: its file in the place of its page, or a blank place
    fn over(
        self: pin::Pin<&mut Self>,
        used: &mut keep::Use,
        sent: reply::Sent,
        (disk, wake): (Option<disk::Disk>, wake::Wake<'_>),
    ) -> task::Poll<reply::Sent> {
        if sent.is_far()
            && let Some(disk) = disk
        {
            return self.stay(used, sent, (disk, wake));
        }
        *used = keep::Use::Blank;
        task::Poll::Ready(sent)
    }

    /// its file is on its way, or has to be opened before anything of the answer is
    #[cold]
    fn stay(
        mut self: pin::Pin<&mut Self>,
        used: &mut keep::Use,
        sent: reply::Sent,
        (disk, wake): (disk::Disk, wake::Wake<'_>),
    ) -> task::Poll<reply::Sent> {
        *used = keep::Use::Live;
        match sent.later() {
            Ok(later) => {
                self.set(Self::pump(page::Pump::open(disk, later)));
                wake.wake();
                task::Poll::Pending
            }
            Err(sent) => {
                if let Some(rest) = sent.file() {
                    self.set(Self::pump(page::Pump::new(disk, rest)));
                }
                task::Poll::Ready(sent)
            }
        }
    }

    #[inline(always)]
    fn again<'d, A, I, E>(
        host: &mut crate::Host<'d, A>,
        ((still, asks), access): &mut Work<'d, A, Self>,
        io: &mut I,
        ends: E,
    ) -> (task::Poll<reply::Sent>, dope_manifold::io::Pause)
    where
        A: run::Server,
        I: io::Io<'d, Peer = ()>,
        E: outs::Outs,
    {
        let (mut job, used) = still.parts();
        let (step, rest) = host.turn(asks, used, io, |turn| {
            if const { A::AROUND } {
                use crate::around::Along;
                job.as_mut().poll(turn, Along::<A, _>::new(ends, access))
            } else {
                job.as_mut().poll(turn, ends)
            }
        });
        let task::Poll::Ready(sent) = step else {
            return (step, rest);
        };
        match job.over(used, sent, (host.disk(), io.wake())) {
            task::Poll::Pending => {
                let (step, due) = (dope_manifold::io::Step::Wait, timer::Due::NONE);
                (task::Poll::Pending, dope_manifold::io::Pause { step, due })
            }
            step => (step, rest),
        }
    }

    #[inline(always)]
    fn goes<'d, 'p, A, I, P>(
        host: &mut crate::Host<'d, A>,
        work: &mut Work<'d, A, Self>,
        io: &mut I,
        pen: reply::Pen<'p, P>,
    ) -> ops::ControlFlow<Option<timer::Due>, reply::Sent>
    where
        A: run::Server,
        I: io::Io<'d, Peer = ()>,
        P: reply::Plan,
    {
        use crate::page::outs::Later;
        use dope_manifold::io::Gone;
        use sark::reply::Load;
        let mut wire = Gone::<Load>::new(io.now(), io.wake());
        match Self::again(host, work, &mut wire, Later::new(pen, io)) {
            (task::Poll::Ready(sent), _) => ops::ControlFlow::Continue(sent),
            (task::Poll::Pending, rest) => {
                let waits = rest.step == dope_manifold::io::Step::Wait;
                ops::ControlFlow::Break(waits.then_some(rest.due))
            }
        }
    }

    #[inline(always)]
    fn flow<'d, 'p, A, I, P>(
        host: &mut crate::Host<'d, A>,
        work: &mut Work<'d, A, Self>,
        io: &mut I,
        pen: reply::Pen<'p, P>,
    ) -> ops::ControlFlow<dope_manifold::io::Pause, reply::Sent>
    where
        A: run::Server,
        I: io::Io<'d, Peer = ()>,
        P: reply::Plan,
    {
        use crate::page::outs::Wire;
        match Self::again(host, work, io, Wire(pen)) {
            (task::Poll::Ready(sent), _) => ops::ControlFlow::Continue(sent),
            (task::Poll::Pending, pause) => ops::ControlFlow::Break(pause),
        }
    }

    fn is_out<'d, A: run::Server>(
        host: &mut crate::Host<'d, A>,
        ((still, asks), access): &mut Work<'d, A, Self>,
    ) -> bool {
        use crate::around::Access as _;
        use dope_fiber::ask::Asks as _;
        let is_out = asks.is_out(&mut host.base, still.used);
        if is_out && let Some(slot) = access.slot() {
            *slot = None;
        }
        is_out
    }
}
