use crate::{hpack, shared};
use dope_manifold::{io, keep};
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
    fn over<'w, O: io::Out<'w, reply::Load>>(
        &mut self,
        host: &mut sark::Host<A::Host>,
        work: &mut shared::Streams<'d, A>,
        wire: &mut io::Io<'w, 'd, O>,
    ) -> io::Pause {
        let mut round = work.round(wire.seen.now);
        while let Some(row) = work.next(&mut round) {
            let at = row.at;
            let message = &mut *row.own;
            let said = row
                .live
                .turn::<T, _>(message, &mut self.shared, host, &mut *wire);
            if !matches!(said, Ok(said) if said.pause.step == io::Step::Wait) {
                work.close(at, host);
            }
        }
        if work.each().next().is_none() {
            return io::Step::Close.into();
        }
        let count = wire.input.bytes().len();
        wire.input.take(count);
        io::Step::Wait.by(work.due())
    }

    /// our hello, its preface and its settings; what is left then of the frames of this turn
    #[cold]
    fn begin<'w, O: io::Out<'w, reply::Load>>(
        &mut self,
        both: &mut shared::Work<'d, A>,
        wire: &mut io::Io<'w, 'd, O>,
    ) -> Result<ops::ControlFlow<io::Pause, u32>, crate::Fault> {
        use crate::{
            Front, ROOM,
            frame::{
                Control,
                kind::{DATA, HEADERS},
            },
        };
        if let shared::Phase::Start(met) = &mut self.shared.phase {
            if wire.out.space().put(&HELLO).is_err() {
                return Ok(ops::ControlFlow::Break(wire.out.tide().full().into()));
            }
            let met = met.take();
            self.shared.phase = met.map_or(shared::Phase::Preface, shared::Phase::Settings);
        }
        if matches!(self.shared.phase, shared::Phase::Preface) {
            use std::task::Poll;
            self.shared.phase = match crate::Preface::take(&mut wire.input) {
                Poll::Ready(Some(met)) => shared::Phase::Settings(met),
                Poll::Pending if !wire.seen.ended => {
                    return Ok(ops::ControlFlow::Break(io::Step::Read.into()));
                }
                Poll::Pending | Poll::Ready(None) => return Err(crate::Fault::BAD),
            };
        }
        if wire.units.spend().is_err() {
            return Ok(ops::ControlFlow::Break(io::Step::Spent.into()));
        }
        if wire.out.space().spare() < ROOM {
            return Ok(ops::ControlFlow::Break(wire.out.tide().full().into()));
        }
        let input = &mut wire.input;
        let first = match Front::read(input.bytes())? {
            Some(front) => match front.kind() {
                HEADERS => front.block(input)?.and(Some(Control::Other)),
                DATA => front.data(input)?.and(Some(Control::Other)),
                _ => match front.control(input) {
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
                let sent = wire.out.space().put(&crate::Frame::ack());
                sent.map_err(|_full| crate::Fault::LOST)?;
                self.shared.phase = shared::Phase::Open;
                Ok(ops::ControlFlow::Continue(FRAMES - 1))
            }
            Some(_) => Err(crate::Fault::BAD),
            None => {
                let is_empty = wire.input.is_empty();
                self.dry(both, &wire.seen, is_empty)
                    .map(ops::ControlFlow::Break)
            }
        }
    }

    /// no whole frame is left to read, `is_bare` if no part of one is and no stream has a row
    fn dry(
        &self,
        (rows, still): &mut shared::Work<'d, A>,
        seen: &io::Seen<'_, 'd>,
        is_bare: bool,
    ) -> Result<io::Pause, crate::Fault> {
        let (mut waits, used) = still.parts();
        if waits.is_short {
            waits.share(&self.shared.trunk.pile, seen.wake(), seen.now);
        }
        let is_none = waits.line.is_empty();
        if is_none {
            use dope_manifold::keep::Use;
            // nothing is left in it but the memory of its line
            waits.over();
            *used = Use::Blank;
        }
        let idle = is_bare && is_none;
        Ok(if seen.ended && !idle {
            return Err(crate::Fault::end(crate::Code::Done));
        } else if seen.ended || idle && matches!(self.shared.phase, shared::Phase::Drain) {
            io::Step::Close.into()
        } else if idle && matches!(self.shared.phase, shared::Phase::Open) {
            io::Step::Rest.into()
        } else {
            io::Step::Read.by(rows.due().min(waits.due()))
        })
    }

    fn run<'w, O: io::Out<'w, reply::Load>>(
        &mut self,
        host: &mut sark::Host<A::Host>,
        both: &mut shared::Work<'d, A>,
        slate: &mut rows::Slate,
        wire: &mut io::Io<'w, 'd, O>,
    ) -> Result<io::Pause, crate::Fault> {
        let mut left = match self.shared.phase {
            shared::Phase::Open | shared::Phase::Drain => 0,
            shared::Phase::End(code) => return Err(crate::Fault::end(code)),
            shared::Phase::Over => return Ok(self.over(host, &mut both.0, wire)),
            _ => match self.begin(&mut *both, wire)? {
                ops::ControlFlow::Continue(left) => left,
                ops::ControlFlow::Break(pause) => return Ok(pause),
            },
        };
        let (work, still) = &mut *both;
        let waits = still.pin().get_mut();
        let now = wire.seen.now;
        self.shared.encoder.at(host.ink.clock.stamp(now));
        if waits.is_short {
            let fed = waits.feed(&self.shared.trunk.pile, &mut wire.out.space());
            if fed.is_err() {
                return Ok(wire.out.tide().full().into());
            }
        }
        let mut round = work.round(now);
        loop {
            use crate::{State, shared::Part};
            use dope_manifold::io::Cause;
            if left == 0 {
                if wire.units.spend().is_err() {
                    return Ok(io::Step::Spent.into());
                }
                left = FRAMES;
            }
            left -= 1;
            let mut next = match self.shared.part.take() {
                Some(Part::Head(at)) => work.at(at.into()),
                Some(Part::Reset(frame)) => {
                    if wire.out.space().put(&frame).is_err() {
                        self.shared.part = Some(Part::Reset(frame));
                        return Ok(wire.out.tide().full().into());
                    }
                    continue;
                }
                None => work.next(&mut round),
            };
            if next.is_none() {
                use crate::{Wave, talk::Site, wave::Halt};
                let site: Site<'_, '_, '_, A, T> = Site {
                    shared: &mut self.shared,
                    peer: &self.peer,
                    work: &mut *work,
                    host: &mut *host,
                    space: wire.out.space(),
                    now,
                    wake: wire.seen.wake(),
                    seat: None,
                    pace: marker::PhantomData,
                };
                let mut wave = Wave {
                    site,
                    waits: &mut *waits,
                    input: wire.input.lend(),
                    left,
                };
                let halt = wave.go(&mut self.decoder, slate);
                left = wave.left;
                let read = wave.input.at() - wire.input.at();
                wire.input.take(read as usize);
                next = match halt? {
                    Halt::Row(at) => work.at(at.into()),
                    Halt::Turn => None,
                    Halt::Dry(is_empty) if self.shared.roll.is_empty() => {
                        return self.dry(both, &wire.seen, is_empty);
                    }
                    // all that has come lies there: each page that reads is asked once
                    Halt::Dry(_) if self.shared.is_fed => {
                        self.shared.is_fed = false;
                        round = work.round(now);
                        work.next(&mut round)
                    }
                    Halt::Dry(_) => return self.dry(both, &wire.seen, false),
                    Halt::Full => return Ok(wire.out.tide().full().into()),
                };
            }
            let Some(row) = next else {
                continue;
            };
            let at = row.at;
            let message = &mut *row.own;
            let said = row
                .live
                .turn::<T, _>(message, &mut self.shared, host, &mut *wire);
            let own = &message.own;
            let id = own.id;
            let error = match said {
                Err(Cause::Protocol(code)) => Some(code),
                Err(Cause::Late) => Some(crate::Code::Cancel),
                Err(_) => return Err(crate::Fault::LOST),
                Ok(said) => match said.pause.step {
                    io::Step::Close if matches!(own.state, State::Close) => {
                        (!own.come.is_last).then_some(crate::Code::Done)
                    }
                    io::Step::Close => Some(crate::Code::Cancel),
                    io::Step::Stuck => Some(crate::Code::Internal),
                    step @ (io::Step::Room | io::Step::Spent) => {
                        if own.is_ahead() {
                            self.shared.part = Some(Part::Head(at as u8));
                        }
                        return Ok(step.into());
                    }
                    io::Step::Read | io::Step::Rest | io::Step::Wait => continue,
                },
            };
            let sent = match error {
                Some(_) if matches!(own.state, State::Left(_)) => Ok(()),
                Some(code) if own.is_ahead() => return Err(crate::Fault::end(code)),
                Some(code) => self.shared.cut(id, code, &mut wire.out.space(), now)?,
                None => Ok(()),
            };
            self.shared.leave::<A>(id, work, host);
            if sent.is_err() {
                return Ok(wire.out.tide().full().into());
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

    fn turn<'w, O: io::Out<'w, reply::Load>>(
        &mut self,
        io::Turn {
            hold,
            host,
            work,
            io: wire,
        }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, convert::Infallible> {
        let work = work.keep();
        let mut slate = host.slate.take().unwrap_or_default();
        let said = self.run(host, work, &mut slate, wire);
        host.slate = Some(slate);
        let code = match said {
            Ok(pause) => return Ok(pause),
            Err(fault) => fault.code,
        };
        self.shared.phase = shared::Phase::End(code);
        let last = self.shared.roll.last;
        let sent = wire.out.space().put(&crate::Frame::goaway(last, code));
        Ok(match sent {
            Ok(()) if self.lost(hold, work, host).is_continue() => io::Step::Wait.by(work.0.due()),
            Ok(()) => io::Step::Close.into(),
            Err(_full) => wire.out.tide().full().into(),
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
