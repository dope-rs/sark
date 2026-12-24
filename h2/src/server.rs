use crate::{hpack, shared};
use dope_manifold::{
    io::{self, Io as _},
    keep,
};
use sark::{pack::rows, reply};
use std::{convert, marker, net, ops};

/// so many frames are read before others have their turn
const FRAMES: u32 = 16;

/// what we say first: our settings, and a window for all streams together
const HELLO: [u8; 46] = {
    use crate::{
        BUDGET, GRANT, Settings,
        frame::kind::SETTINGS,
        settings::{self, LIST, PUSH, WINDOW},
    };
    use sark::head::LIMIT;
    use std::num::NonZeroU32;
    let mut hello = [0; 46];
    let (head, rest) = hello.split_at_mut(crate::Frame::HEAD);
    head.copy_from_slice(&crate::Frame::head(SETTINGS, 0, 0, 24));
    let (body, more) = rest.split_at_mut(24);
    let rows = [
        (PUSH, 0),
        (settings::STREAMS, crate::STREAMS as u32),
        (WINDOW, GRANT),
        (LIST, LIMIT as u32),
    ];
    let mut at = 0;
    while at < rows.len() {
        let (id, value) = rows[at];
        let (name, rest) = body.split_at_mut(6 * at).1.split_at_mut(2);
        name.copy_from_slice(&id.to_be_bytes());
        rest.split_at_mut(4).0.copy_from_slice(&value.to_be_bytes());
        at += 1;
    }
    let size = BUDGET - Settings::INITIAL.window as u32;
    if let Some(size) = NonZeroU32::new(size) {
        more.copy_from_slice(&crate::Frame::window(None, size));
    }
    hello
};

/// one connection of HTTP/2 to the pages of `A`, with the limits of time of `T`
pub struct Server<A, T> {
    shared: crate::Shared,
    decoder: hpack::Decoder,
    peer: Option<net::SocketAddr>,
    app: marker::PhantomData<fn(A, T)>,
}

impl<'d, A, T> Server<A, T>
where
    A: sark::App<'d>,
    T: io::Pace,
    A::Host: keep::Lent<shared::Slot<'d, A>>,
{
    /// `met` is the preface, if who opens the connection has taken it off already
    pub fn start(from: io::Origin<'_>, met: Option<crate::Preface>) -> Self {
        Self {
            shared: crate::Shared::new(met),
            decoder: hpack::Decoder::default(),
            peer: from.peer.map(|peer| peer.into_std()),
            app: marker::PhantomData,
        }
    }

    /// its peer is gone, some pages end by themselves what they have begun
    #[cold]
    fn over<I: io::Io<'d, Peer = (), Load = reply::Load>>(
        &mut self,
        host: &mut sark::Host<A::Host>,
        work: &mut shared::Streams<'d, A>,
        wire: &mut I,
    ) -> io::Said<I::Brand> {
        let mut round = work.round(wire.now());
        while let Some(row) = work.next(&mut round) {
            let at = row.at;
            let message = &mut *row.own;
            let step = row
                .live
                .turn::<T, _>(message, &mut self.shared, host, &mut *wire);
            if !matches!(step, Ok(said) if said.step() == io::Step::Wait) {
                work.close(at, host);
            }
        }
        if work.each().next().is_none() {
            return wire.close().open();
        }
        let mut input = wire.input();
        input.take(input.bytes().len());
        wire.wait().by(work.due()).open()
    }

    /// our hello, its preface and its settings; what is left then of the frames of this turn
    #[cold]
    fn begin<I: io::Io<'d, Peer = (), Load = reply::Load>>(
        &mut self,
        both: &mut shared::Work<'d, A>,
        wire: &mut I,
    ) -> Result<ops::ControlFlow<io::Said<I::Brand>, u32>, crate::Fault> {
        use crate::{
            Front, ROOM,
            frame::{
                Control,
                kind::{DATA, HEADERS},
            },
        };
        if let shared::Phase::Start(met) = &mut self.shared.phase {
            if let Err(stall) = wire.space().put(&HELLO) {
                return Ok(ops::ControlFlow::Break(wire.again(stall).open()));
            }
            let met = met.take();
            self.shared.phase = met.map_or(shared::Phase::Preface, shared::Phase::Settings);
        }
        if matches!(self.shared.phase, shared::Phase::Preface) {
            use std::task::Poll;
            self.shared.phase = match crate::Preface::take(&mut wire.input()) {
                Poll::Ready(Some(met)) => shared::Phase::Settings(met),
                Poll::Pending if !wire.is_ended() => {
                    return Ok(ops::ControlFlow::Break(wire.read().open()));
                }
                Poll::Pending | Poll::Ready(None) => return Err(crate::Fault::BAD),
            };
        }
        if let Err(stall) = wire.spend().and_then(|()| wire.space().fits(ROOM)) {
            return Ok(ops::ControlFlow::Break(wire.again(stall).open()));
        }
        let (mut input, mut space) = wire.split(());
        let first = match Front::read(input.bytes())? {
            Some(front) => match front.kind() {
                HEADERS => front.block(&mut input)?.and(Some(Control::Other)),
                DATA => front.data(&mut input)?.and(Some(Control::Other)),
                _ => match front.control(&mut input) {
                    Err(fault) if fault.stream.is_some() => return Err(crate::Fault::BAD),
                    control => control?,
                },
            },
            None => None,
        };
        match first {
            Some(Control::Settings(rows)) => {
                // no stream stands yet whose window it could move
                let _windows = self.shared.hear(rows)?;
                let sent = space.put(&crate::Frame::ack());
                sent.map_err(|_stall| crate::Fault::LOST)?;
                self.shared.phase = shared::Phase::Open;
                Ok(ops::ControlFlow::Continue(FRAMES - 1))
            }
            Some(_) => Err(crate::Fault::BAD),
            None => {
                let is_empty = input.is_empty();
                self.dry(both, wire, is_empty).map(ops::ControlFlow::Break)
            }
        }
    }

    /// no whole frame is left to read, `is_bare` if no part of one is and no stream has a row
    fn dry<I: io::Io<'d, Peer = (), Load = reply::Load>>(
        &mut self,
        (rows, still): &mut shared::Work<'d, A>,
        wire: &mut I,
        is_bare: bool,
    ) -> Result<io::Said<I::Brand>, crate::Fault> {
        let (mut waits, used) = still.parts();
        if waits.is_short {
            waits.share(&self.shared.trunk.pile, wire.wake(), wire.now());
        }
        let is_none = waits.line.is_empty();
        if is_none {
            use dope_manifold::keep::Use;
            // nothing is left in it but the memory of its line
            waits.over();
            *used = Use::Blank;
        }
        let idle = is_bare && is_none;
        let answer = if wire.is_ended() && !idle {
            return Err(crate::Fault::end(crate::Code::Done));
        } else if wire.is_ended() || idle && matches!(self.shared.phase, shared::Phase::Drain) {
            wire.close()
        } else if idle && matches!(self.shared.phase, shared::Phase::Open) {
            wire.rest()
        } else {
            wire.read().by(rows.due().min(waits.due()))
        };
        Ok(answer.open())
    }

    fn run<I: io::Io<'d, Peer = (), Load = reply::Load>>(
        &mut self,
        host: &mut sark::Host<A::Host>,
        both: &mut shared::Work<'d, A>,
        slate: &mut rows::Slate,
        wire: &mut I,
    ) -> Result<io::Said<I::Brand>, crate::Fault> {
        let mut left = match self.shared.phase {
            shared::Phase::Open | shared::Phase::Drain => 0,
            shared::Phase::End(code) => return Err(crate::Fault::end(code)),
            shared::Phase::Over => return Ok(self.over(host, &mut both.0, wire)),
            _ => match self.begin(&mut *both, wire)? {
                ops::ControlFlow::Continue(left) => left,
                ops::ControlFlow::Break(said) => return Ok(said),
            },
        };
        let (work, still) = &mut *both;
        let waits = still.pin().get_mut();
        let now = wire.now();
        self.shared.encoder.at(host.ink.clock.stamp(now));
        if waits.is_short
            && let Err(stall) = waits.feed(&self.shared.trunk.pile, &mut wire.space())
        {
            return Ok(wire.again(stall).open());
        }
        let mut round = work.round(now);
        loop {
            use crate::{State, shared::Part};
            use dope_manifold::io::{Cause, Why};
            if left == 0 {
                if let Err(stall) = wire.spend() {
                    return Ok(wire.again(stall).open());
                }
                left = FRAMES;
            }
            left -= 1;
            let mut next = match self.shared.part.take() {
                Some(Part::Head(at)) => work.at(at.into()),
                Some(Part::Reset(frame)) => {
                    if let Err(stall) = wire.space().put(&frame) {
                        self.shared.part = Some(Part::Reset(frame));
                        return Ok(wire.again(stall).open());
                    }
                    continue;
                }
                None => work.next(&mut round),
            };
            if next.is_none() {
                use crate::{Wave, talk::Site, wave::Halt};
                let wake = wire.wake();
                let (input, space) = wire.split(());
                let site: Site<'_, '_, '_, A, T, _> = Site {
                    shared: &mut self.shared,
                    peer: &self.peer,
                    work: &mut *work,
                    host: &mut *host,
                    space,
                    now,
                    wake,
                    seat: None,
                    pace: marker::PhantomData,
                };
                let mut wave = Wave {
                    site,
                    waits: &mut *waits,
                    input,
                    left,
                };
                let halt = wave.go(&mut self.decoder, slate);
                left = wave.left;
                next = match halt? {
                    Halt::Row(at) => work.at(at.into()),
                    Halt::Turn => None,
                    Halt::Dry(is_empty) if self.shared.roll.is_empty() => {
                        return self.dry(both, wire, is_empty);
                    }
                    // all that has come lies there: each page that reads is asked once
                    Halt::Dry(_) if self.shared.is_fed => {
                        self.shared.is_fed = false;
                        round = work.round(now);
                        work.next(&mut round)
                    }
                    Halt::Dry(_) => return self.dry(both, wire, false),
                    Halt::Full(stall) => return Ok(wire.again(stall).open()),
                };
            }
            let Some(row) = next else {
                continue;
            };
            let at = row.at;
            let message = &mut *row.own;
            let step = row
                .live
                .turn::<T, _>(message, &mut self.shared, host, &mut *wire);
            let own = &message.own;
            let id = own.id;
            let error = match step {
                Err(Cause::Protocol(code)) => Some(code),
                Err(Cause::Late) => Some(crate::Code::Cancel),
                Err(_) => return Err(crate::Fault::LOST),
                Ok(said) => match said.step() {
                    io::Step::Close if matches!(own.state, State::Close) => {
                        (!own.come.is_last).then_some(crate::Code::Done)
                    }
                    io::Step::Close => Some(crate::Code::Cancel),
                    io::Step::Again(Why::Never) => Some(crate::Code::Internal),
                    io::Step::Again(why) => {
                        if own.is_ahead() {
                            self.shared.part = Some(Part::Head(at as u8));
                        }
                        use dope_manifold::io::Stall;
                        return Ok(wire.again(Stall::new(why)).open());
                    }
                    _ => continue,
                },
            };
            let sent = match error {
                Some(_) if matches!(own.state, State::Left(_)) => Ok(()),
                Some(code) if own.is_ahead() => return Err(crate::Fault::end(code)),
                Some(code) => self.shared.cut(id, code, &mut wire.space(), now)?,
                None => Ok(()),
            };
            self.shared.leave::<A>(id, work, host);
            if let Err(stall) = sent {
                return Ok(wire.again(stall).open());
            }
        }
    }
}

impl<'d, A, T> io::Protocol<'d> for Server<A, T>
where
    A: sark::App<'d>,
    T: io::Pace,
    A::Host: keep::Lent<shared::Slot<'d, A>>,
{
    type Host = sark::Host<A::Host>;
    type Hold = ();
    type Work = shared::Work<'d, A>;
    type Load = reply::Load;
    type Error = convert::Infallible;

    const RX: usize = crate::Frame::MOST;
    const TX: usize = crate::SENDS;
    const DUPLEX: bool = true;
    const FIRST: bool = true;

    fn open(_: &mut Self::Host, _: &mut (), from: io::Origin) -> Self {
        Self::start(from, None)
    }

    fn turn<I: io::Io<'d, Peer = (), Load = reply::Load>>(
        &mut self,
        io::Turn {
            hold,
            host,
            work,
            io: mut wire,
        }: io::Turn<'_, 'd, Self, I>,
    ) -> Result<io::Answer<I>, convert::Infallible> {
        let work = work.keep();
        let mut slate = host.slate.take().unwrap_or_default();
        let said = self.run(host, work, &mut slate, &mut wire);
        host.slate = Some(slate);
        let code = match said {
            Ok(said) => return Ok(said.pass(wire)),
            Err(fault) => fault.code,
        };
        self.shared.phase = shared::Phase::End(code);
        let last = self.shared.roll.last;
        let sent = wire.space().put(&crate::Frame::goaway(last, code));
        Ok(match sent {
            Ok(()) if self.lost(hold, work, host).is_continue() => wire.wait().by(work.0.due()),
            Ok(()) => wire.close(),
            Err(stall) => wire.again(stall),
        })
    }

    fn lost(
        &mut self,
        (): &mut (),
        (work, still): &mut Self::Work,
        host: &mut Self::Host,
    ) -> ops::ControlFlow<()> {
        still.pin().over();
        let mut is_left = false;
        for at in work.places() {
            use crate::shared::Lost;
            let lost = self.shared.lose::<A, T>(at as u8, work, host);
            is_left |= matches!(lost, Lost::Stays);
        }
        if !is_left {
            return ops::ControlFlow::Break(());
        }
        self.shared.phase = shared::Phase::Over;
        ops::ControlFlow::Continue(())
    }

    fn late(&mut self, work: Option<&mut Self::Work>) -> ops::ControlFlow<()> {
        let is_idle = |(rows, still): &mut Self::Work| {
            rows.due().is_none() && still.parts().0.line.is_empty()
        };
        if work.is_none_or(is_idle) {
            self.shared.phase = shared::Phase::End(crate::Code::Done);
        }
        ops::ControlFlow::Continue(())
    }
}
