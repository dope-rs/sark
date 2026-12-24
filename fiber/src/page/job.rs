use crate::{
    disk, host,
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
    fn again<'d, A: run::Server, E: outs::Outs>(
        host: &mut crate::Host<'d, A>,
        ((still, asks), access): &mut Work<'d, A, Self>,
        (time, lent): host::Wire<'_, 'd>,
        ends: E,
    ) -> (task::Poll<reply::Sent>, u32, sark::Pause) {
        let (mut job, used) = still.parts();
        let mut turn = host.turn((&mut *asks, &mut *used), (time, lent));
        let step = if const { A::AROUND } {
            use crate::around::Along;
            let ends = Along::<A, _>::new(ends, access);
            job.as_mut().poll(&mut turn, ends)
        } else {
            job.as_mut().poll(&mut turn, ends)
        };
        let at = turn.io.input.at();
        let pause = turn.rest();
        host.back(asks);
        let task::Poll::Ready(sent) = step else {
            return (step, at, pause);
        };
        match job.over(used, sent, (host.disk(), time.1)) {
            task::Poll::Pending => (task::Poll::Pending, at, io::Step::Wait.into()),
            step => (step, at, pause),
        }
    }

    /// what waited is polled as it was called, without a wire
    #[inline(always)]
    fn goes<'d, A: run::Server, C: reply::Carrier>(
        host: &mut crate::Host<'d, A>,
        seat: sark::Seat<'_, 'd, Work<'d, A, Self>>,
        out: reply::Out<'_, C>,
    ) -> ops::ControlFlow<Option<timer::Due>, reply::Sent> {
        let mut end = 0;
        let lent = dope_fiber::Lent::alone(&mut end);
        let wire = ((seat.now, seat.wake), lent);
        let (step, _, pause) = Self::again(host, seat.work, wire, out);
        match step {
            task::Poll::Ready(sent) => ops::ControlFlow::Continue(sent),
            task::Poll::Pending => {
                let waits = pause.step == io::Step::Wait;
                ops::ControlFlow::Break(waits.then_some(pause.due))
            }
        }
    }

    /// what reads or writes as it goes has the wire itself
    #[inline(always)]
    fn flow<'w, 'd, A, O, P>(
        host: &mut crate::Host<'d, A>,
        work: &mut Work<'d, A, Self>,
        wire: &mut io::Io<'w, 'd, O>,
        pen: reply::Pen<'_, P>,
    ) -> ops::ControlFlow<sark::Pause, reply::Sent>
    where
        A: run::Server,
        O: io::Out<'w, reply::Load>,
        P: reply::Plan,
    {
        use crate::page::outs::Wire;
        let time = (wire.seen.now, wire.seen.wake());
        let lent = dope_fiber::Lent::on(wire);
        let (step, at, pause) = Self::again(host, work, (time, lent), Wire(pen));
        wire.input.take((at - wire.input.at()) as usize);
        match step {
            task::Poll::Ready(sent) => ops::ControlFlow::Continue(sent),
            task::Poll::Pending => ops::ControlFlow::Break(pause),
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
