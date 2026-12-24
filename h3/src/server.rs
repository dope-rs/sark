use crate::talk;
use dope::{timer, wake};
use dope_manifold::{io, keep, post};
use dope_quic::{app, codec, stream};
use dope_sys::socket::addr;
use sark::reply;
use std::{marker, net, ops};

pub struct Server<A, T> {
    peer: Option<net::SocketAddr>,
    control: crate::Control,
    app: marker::PhantomData<fn(A, T)>,
}

impl<'d, A: sark::App<'d>, T> Server<A, T> {
    /// the section of the request, or how much lies before it that is nobody's
    fn section<'b>(
        mut left: u64,
        input: &mut io::Input<'b>,
        ended: bool,
    ) -> Result<ops::ControlFlow<u64, &'b [u8]>, talk::Fault> {
        loop {
            use crate::Kind;
            if left != 0 {
                use crate::front::skip;
                if !skip(input, &mut left, ended)? {
                    return Ok(ops::ControlFlow::Break(left));
                }
            }
            let Some(header) = crate::Front::read(input.bytes(), ended)? else {
                return if ended {
                    Err(crate::Code::Short.into())
                } else {
                    Ok(ops::ControlFlow::Break(0))
                };
            };
            match header.kind {
                Kind::Headers => {
                    use sark::Refusal;
                    let whole = header.whole().ok_or(Refusal::Head)?;
                    let bytes = input.take(whole);
                    return Ok(match bytes.and_then(|bytes| bytes.get(header.width..)) {
                        Some(block) => ops::ControlFlow::Continue(block),
                        None => ops::ControlFlow::Break(0),
                    });
                }
                Kind::Other => {
                    input.take(header.width);
                    left = header.size;
                }
                _ => return Err(crate::Code::Order.into()),
            }
        }
    }

    /// `left` bytes before the head are nobody's
    fn ask<'r, R: io::Room<'r>>(
        &mut self,
        host: &mut sark::Host<A::Host>,
        work: keep::Work<'_, talk::Work<A::Held, A::Work>>,
        left: u64,
        (input, room): (&mut io::Input<'_>, R),
        (ended, now, wake): (bool, timer::Tick, wake::Wake<'d>),
    ) -> crate::Result<talk::Went> {
        use crate::{
            qpack::Block,
            talk::{Ask, Behind, Site},
        };
        use sark::{
            pack::rows::{Section, Slate, Tally},
            reply::Offer,
        };
        let near = match left {
            0 => crate::Front::head(input),
            _ => None,
        };
        let block = match near {
            Some(block) => Ok(ops::ControlFlow::Continue(block)),
            None => Self::section(left, input, ended),
        };
        let mut site = Site::<A> {
            app: &mut host.app,
            ink: &mut host.ink,
            spare: &mut host.spare,
            peer: &self.peer,
            work,
            behind: Behind { input, ended },
            now,
            wake,
        };
        let block = match block {
            Ok(ops::ControlFlow::Continue(block)) => block,
            Ok(ops::ControlFlow::Break(left)) => {
                if left != 0 {
                    site.work.keep().0.0 = Some(crate::Talk(talk::Stage::Skip(left)));
                }
                return Ok(talk::Went::More);
            }
            Err(fault) => return site.fault(room, fault, Offer::default()),
        };
        let Slate { rows, text, query } = &mut **host.slate.get_or_insert_default();
        let mut tally = Tally::default();
        text.cut(0);
        Block::new(block)?.read(text, (rows, &mut tally), A::PATHS)?;
        Ask::go(&mut site, room, &Section::new(rows, text, &tally), query)
    }

    /// a turn without a peer: only what was left goes on
    fn left<I: dope_manifold::io::Io<'d, Peer = (), Load = reply::Load>>(
        &mut self,
        host: &mut sark::Host<A::Host>,
        work: keep::Work<'_, talk::Work<A::Held, A::Work>>,
        mut io: I,
    ) -> io::Answer<I> {
        if let keep::Work::Kept((keep::Plain(state), work)) = work {
            if let Some(left) = state.as_ref().and_then(crate::Talk::gone)
                && let Some(due) = talk::Later::<A, I>::rest(host, work, &mut io, left)
            {
                return io.wait().by(due);
            }
            *state = None;
            self.control.queue.ring(io.wake());
        }
        io.close()
    }

    /// a request that has been looked at before
    fn again<I: dope_manifold::io::Io<'d, Peer = (), Load = reply::Load>>(
        &mut self,
        host: &mut sark::Host<A::Host>,
        hold: &mut app::Hold,
        work: &mut talk::Work<A::Held, A::Work>,
        mut io: I,
    ) -> crate::Result<io::Answer<I>> {
        let later = talk::Later::<A, _> {
            queue: &mut self.control.queue,
            peer: &self.peer,
            host,
            work,
            hold: &mut *hold,
            io: &mut io,
        };
        let said = later.go();
        self.control.queue.ring(io.wake());
        self.settle(hold, work, said, io)
    }

    /// a stream whose answer has begun reads nothing more of its request
    fn settle<I: dope_manifold::io::Io<'d, Peer = ()>>(
        &mut self,
        hold: &mut app::Hold,
        work: &talk::Work<A::Held, A::Work>,
        said: crate::Result<io::Said<I::Brand>>,
        io: I,
    ) -> crate::Result<io::Answer<I>> {
        let said = match said {
            Ok(said) => said,
            Err(code) => return self.fail(hold, code, io),
        };
        if !io.is_ended()
            && let Some(crate::Talk(talk::Stage::Open(stay, _))) = &work.0.0
            && stay.is_said()
        {
            hold.stop(crate::Code::Done.into());
        }
        Ok(said.pass(io))
    }

    /// what ends one stream and what ends the connection
    fn fail<I: dope_manifold::io::Io<'d, Peer = ()>>(
        &mut self,
        hold: &mut app::Hold,
        code: crate::Code,
        io: I,
    ) -> crate::Result<io::Answer<I>> {
        match code {
            crate::Code::Message | crate::Code::Short | crate::Code::Internal => {
                use sark::Cost;
                self.control.quota.charge(Cost::Broken, io.now())?;
                hold.reset(code.into());
                hold.stop(code.into());
                Ok(io.close())
            }
            code => Err(code),
        }
    }
}

impl<'d, A: sark::App<'d>, T: io::Pace> io::Protocol<'d> for Server<A, T> {
    type Host = sark::Host<A::Host>;
    type Hold = app::Hold;
    type Work = talk::Work<A::Held, A::Work>;
    type Load = reply::Load;
    type Error = crate::Code;
    const RX: usize = crate::Front::WINDOW;
    const TX: usize = crate::Front::WINDOW;
    const DUPLEX: bool = true;
    const FIRST: bool = false;

    fn open(_: &mut Self::Host, _: &mut app::Hold, from: io::Origin<'_>) -> Self {
        Self {
            peer: from.peer.map(|addr| addr.into_std()),
            control: crate::Control::new(),
            app: marker::PhantomData,
        }
    }

    fn turn<I: dope_manifold::io::Io<'d, Peer = (), Load = Self::Load>>(
        &mut self,
        io::Turn {
            host,
            hold,
            mut work,
            mut io,
        }: io::Turn<'_, 'd, Self, I>,
    ) -> crate::Result<io::Answer<I>> {
        if const { I::GONE } {
            return Ok(self.left(host, work, io));
        }
        if hold.id.dir() == stream::Dir::Uni {
            return self.control.turn(hold, io);
        }
        let mut left = 0;
        if let keep::Work::Kept(work) = &mut work {
            match &work.0.0 {
                Some(crate::Talk(talk::Stage::Open(..))) => {
                    return self.again(host, hold, work, io);
                }
                Some(crate::Talk(talk::Stage::Skip(count))) => left = *count,
                None => {}
            }
            work.0.0 = None;
        }
        let turn = (io.is_ended(), io.now(), io.wake());
        let (mut input, room) = io.parts(());
        let parts = (&mut input, room);
        match self.ask(host, work.lend(), left, parts, turn) {
            Ok(talk::Went::Over) => Ok(io.close()),
            Ok(talk::Went::More) => Ok(io.read()),
            Ok(talk::Went::Stays) => self.again(host, hold, work.keep(), io),
            Ok(talk::Went::Waits(due)) => {
                let said = dope_manifold::io::Io::wait(&mut io).by(due).open();
                self.settle(hold, work.keep(), Ok(said), io)
            }
            Err(code) => self.fail(hold, code, io),
        }
    }

    fn lost(
        &mut self,
        _: &mut app::Hold,
        (keep::Plain(state), work): &mut Self::Work,
        host: &mut Self::Host,
    ) -> ops::ControlFlow<()> {
        if state.as_ref().and_then(crate::Talk::gone).is_none() {
            use sark::Gone;
            let share = state.take().and_then(crate::Talk::share);
            let left = Gone::new::<A, T>(&mut host.app, work).map(crate::Talk::left);
            *state = match share {
                Some(share) => left.map(|talk| talk.hold(share)),
                None => left,
            };
        }
        match state {
            Some(_) => ops::ControlFlow::Continue(()),
            None => ops::ControlFlow::Break(()),
        }
    }

    fn late(&mut self, work: Option<&mut Self::Work>) -> ops::ControlFlow<()> {
        match work.and_then(|(state, _work)| state.0.as_ref()) {
            Some(crate::Talk(talk::Stage::Open(_, true))) => ops::ControlFlow::Continue(()),
            _ => ops::ControlFlow::Break(()),
        }
    }
}

impl<'d, A: sark::App<'d>, T: io::Pace> app::App<'d> for Server<A, T>
where
    A::Host: keep::Lent<keep::Slot<talk::Work<A::Held, A::Work>, stream::Flow>>,
{
    type Path = addr::Internet;
    type Pace = T;
    const STREAMS: [u16; 2] = crate::OPEN;
    /// what each stream may bring unasked, and with it all that the pile can owe: nobody stands in another's way
    const DATA: [u32; 2] = {
        use crate::STREAMS;
        use sark::Pile;
        let sum = STREAMS as u64 * Pile::FREE + 2 * Pile::MOST;
        // told anew when half of it is gone, so half of it always stands
        let all = 2 * sum;
        assert!(all <= u32::MAX as u64);
        [Pile::FREE as u32, all as u32]
    };
    const DATAGRAM: u16 = 0;
    const MTU: u16 = 1452;

    fn land(host: &mut Self::Host, now: timer::Tick) {
        host.ink.clock.stamp(now);
    }

    fn run<I: post::Post<'d>>(
        &mut self,
        host: &mut Self::Host,
        conn: &mut app::Conn<'_, 'd, Self, I>,
    ) -> Result<timer::Due, io::Stall<I::Brand>> {
        let crate::Control { hello, queue, .. } = &mut self.control;
        if hello.is_none() {
            *hello = conn.open(host, stream::Dir::Uni);
        }
        let mut held = queue.pile.held();
        while let Some(id) = queue.next(&mut held) {
            conn.call(id);
        }
        Ok(timer::Due::NONE)
    }

    fn reset(
        &mut self,
        _: &mut Self::Host,
        now: timer::Tick,
        id: stream::Id,
        _: codec::Varint,
    ) -> crate::Result<()> {
        self.control.cut(id, now)
    }

    fn stop(
        &mut self,
        _: &mut Self::Host,
        now: timer::Tick,
        id: stream::Id,
        _: codec::Varint,
    ) -> crate::Result<()> {
        self.control.cut(id, now)
    }

    fn code(cause: io::Cause<&crate::Code>) -> codec::Varint {
        match cause {
            io::Cause::Done => crate::Code::Done.into(),
            io::Cause::Protocol(code) => (*code).into(),
            io::Cause::Late => crate::Code::Cancel.into(),
            _ => crate::Code::Internal.into(),
        }
    }
}
