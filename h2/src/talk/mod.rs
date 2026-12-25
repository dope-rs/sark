use dope_manifold::io;
use sark::reply;
use std::{marker, ops};

mod ask;
mod asker;
mod flow;
mod later;
mod send;
mod site;
mod state;
mod stream;
mod went;
mod whole;

pub(crate) use ask::Ask;
pub(crate) use asker::Asker;
pub(crate) use flow::Flow;
pub(crate) use later::Later;
pub(crate) use send::Send;
pub(crate) use site::Site;
pub(crate) use state::State;
pub(crate) use stream::Stream;
pub(crate) use went::Went;

/// one stream, from the call of its page to the end of its answer
pub struct Talk<A> {
    pub(crate) own: Stream,
    moved: bool,
    app: marker::PhantomData<fn(A)>,
}

/// `Err`: nothing of it is out, and there is no place for its text
fn follow(
    hold: &mut crate::Shared,
    own: &mut Stream,
    sent: reply::Sent,
) -> Result<(), crate::Code> {
    if matches!(sent, reply::Sent::Busy) {
        return Err(crate::Code::Internal);
    }
    let more = reply::More::from(sent);
    hold.encoder.sent();
    hold.spend(&mut own.cap, more.near);
    own.state = State::follow(more);
    Ok(())
}

impl<A> From<Stream> for Talk<A> {
    fn from(own: Stream) -> Self {
        Self {
            own,
            moved: false,
            app: marker::PhantomData,
        }
    }
}

impl<A> Default for Talk<A> {
    fn default() -> Self {
        Stream::default().into()
    }
}

impl<'d, A: sark::App<'d>> Talk<A> {
    fn step<'w, O: io::Out<'w, reply::Owed>>(
        &mut self,
        io::Turn {
            host,
            hold,
            work,
            io: wire,
        }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, crate::Code> {
        let work = work.keep();
        let own = &mut self.own;
        let sark::Host { app, ink, .. } = host;
        let id = own.id;
        own.is_shut = false;
        loop {
            use crate::ROOM;
            use sark::reply::Out;
            let sent = match &mut own.state {
                State::Sends(send) => {
                    if send.is_ahead()
                        && let Err(step) =
                            send.head((&mut wire.out, &wire.seen), id, &mut hold.encoder)
                    {
                        return Ok(step.into());
                    }
                    let mut is_done = send.is_done();
                    while !is_done {
                        let most = hold.most(&own.cap);
                        if most == 0 {
                            own.is_shut = true;
                            return Ok(io::Step::Wait.into());
                        }
                        match send.data((&mut wire.out, &wire.seen), id, most) {
                            Ok((sent, is_over)) => {
                                hold.spend(&mut own.cap, sent);
                                is_done = is_over;
                            }
                            Err(step) => return Ok(step.into()),
                        }
                    }
                    let tail = send.tail();
                    own.state = tail.map_or(State::Close, State::Sends);
                    continue;
                }
                State::End => {
                    let last = crate::Frame::data(id.get(), 0, true);
                    if wire.out.space().put(&last).is_err() {
                        return Ok(wire.out.tide().full().into());
                    }
                    own.state = State::Close;
                    return Ok(io::Step::Close.into());
                }
                State::Close => return Ok(io::Step::Close.into()),
                State::Left(left) => {
                    let most = hold.most(&own.cap);
                    let pen = hold.pen(ink, (id, most), own.offer, &wire.seen);
                    return Ok(match left.turn::<A>((app, work), wire.seen, pen) {
                        Some(due) => io::Step::Wait.by(due),
                        None => io::Step::Close.into(),
                    });
                }
                State::Runs(kept) => {
                    if wire.out.space().spare() < ROOM && wire.out.widen(&wire.seen).is_err() {
                        return Ok(wire.out.tide().full().into());
                    }
                    use sark::Seat;
                    let most = hold.most(&own.cap);
                    let mut pen = hold.pen(ink, (id, most), own.offer, &wire.seen);
                    pen.terms = kept.as_ref().and_then(|kept| kept.terms());
                    let seat = Seat {
                        work: &mut *work,
                        seen: &wire.seen,
                    };
                    match A::poll(app, seat, Out::new(pen, wire.out.space())) {
                        ops::ControlFlow::Break(due) => {
                            use sark::Due;
                            let due = due.unwrap_or(Due::NONE);
                            own.is_due = !due.is_none();
                            return Ok(io::Step::Wait.by(due));
                        }
                        ops::ControlFlow::Continue(sent) => sent,
                    }
                }
                State::Flows(flow) => {
                    use crate::talk::flow::Wire;
                    let is_open = match &mut flow.wire {
                        Wire::Shut(_) => {
                            if wire.out.space().spare() < ROOM
                                && wire.out.widen(&wire.seen).is_err()
                            {
                                return Ok(wire.out.tide().full().into());
                            }
                            false
                        }
                        Wire::Open(ahead, _) => {
                            if let Some(head) = ahead {
                                if let Err(step) =
                                    head.head((&mut wire.out, &wire.seen), id, &mut hold.encoder)
                                {
                                    return Ok(step.into());
                                }
                                *ahead = None;
                            }
                            true
                        }
                    };
                    let most = hold.most(&own.cap);
                    let seen = wire.seen;
                    let mut pen = hold.pen(ink, (id, most), own.offer, &seen);
                    pen.carrier.is_open = is_open;
                    let before = flow.held();
                    let (step, wrote) =
                        flow.poll::<A, _>((&mut *app, &mut *work), wire, pen, own.come.is_last);
                    hold.spend(&mut own.cap, wrote);
                    use sark::Pause;
                    match step {
                        ops::ControlFlow::Continue(sent) => match flow.wire {
                            Wire::Shut(_) => sent,
                            Wire::Open(_, left) => {
                                if sent.is_lost() || left.is_some_and(|n| n != 0) {
                                    return Err(crate::Code::Internal);
                                }
                                let more = reply::More::from(sent);
                                own.state = match more.text {
                                    Some(lines) => {
                                        hold.encoder.sent();
                                        State::Sends(Send::new(lines, more.head, None))
                                    }
                                    None => State::End,
                                };
                                continue;
                            }
                        },
                        ops::ControlFlow::Break(Pause { step, due }) => {
                            if let Wire::Shut(Some(link)) = &flow.wire
                                && let Some(opening) = link.take()
                            {
                                use sark::reply::Opened;
                                let most = hold.most(&own.cap);
                                let pen = hold.pen(ink, (id, most), own.offer, &seen);
                                let sent = match opening.send(Out::new(pen, wire.out.space())) {
                                    Opened::Flows(sent) => sent,
                                    Opened::Ends(sent) => {
                                        follow(hold, own, sent)?;
                                        continue;
                                    }
                                };
                                let more = reply::More::from(sent);
                                hold.encoder.sent();
                                let text = more.text;
                                let ahead = text.map(|load| Send::new(load, more.head, None));
                                flow.wire = Wire::Open(ahead, None);
                                continue;
                            }
                            own.is_due = !due.is_none();
                            if step == io::Step::Read && (1..before).contains(&flow.held()) {
                                if wire.units.spend().is_err() {
                                    self.moved = true;
                                    return Ok(io::Step::Spent.into());
                                }
                                continue;
                            }
                            let left = hold.most(&own.cap);
                            if step == io::Step::Room
                                && left != 0
                                && wire.out.widen(&wire.seen).is_ok()
                            {
                                continue;
                            }
                            own.is_shut = is_open
                                && match step {
                                    io::Step::Room => left == 0,
                                    io::Step::Stuck => {
                                        use crate::Settings;
                                        left < Settings::INITIAL.frame as usize
                                    }
                                    _ => false,
                                };
                            let step = if own.is_shut { io::Step::Wait } else { step };
                            return Ok(step.by(due));
                        }
                    }
                }
            };
            let sent = match sent {
                reply::Sent::Busy => {
                    use sark::{Refusal, Response as _};
                    let pen = own.pen(hold, ink, &wire.seen);
                    Refusal::Busy.send(Out::new(pen, wire.out.space()))
                }
                sent => sent,
            };
            follow(hold, own, sent)?;
        }
    }
}

impl<'d, A: sark::App<'d>> io::Protocol<'d> for Talk<A> {
    type Host = sark::Host<A::Host>;
    type Hold = crate::Shared;
    type Work = A::Work;
    type Load = reply::Owed;
    type Error = crate::Code;

    const RX: usize = crate::Frame::MOST;
    const TX: usize = crate::SENDS;
    const DUPLEX: bool = true;
    const FIRST: bool = true;

    fn open(_: &mut Self::Host, _: &mut Self::Hold, _: io::Origin) -> Self {
        Self::default()
    }

    fn late(&mut self, _: Option<&mut Self::Work>) -> ops::ControlFlow<()> {
        if self.own.is_due || matches!(self.own.state, State::Left(_)) {
            ops::ControlFlow::Continue(())
        } else {
            ops::ControlFlow::Break(())
        }
    }

    fn turn<'w, O: io::Out<'w, reply::Owed>>(
        &mut self,
        io::Turn {
            host,
            hold,
            work,
            io: wire,
        }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, crate::Code> {
        let held = self.own.held();
        let turn = io::Turn {
            host,
            hold: &mut *hold,
            work,
            io: &mut *wire,
        };
        let pause = self.step(turn)?;
        if pause.step == io::Step::Close {
            return Ok(pause);
        }
        if self.own.held() < held {
            self.moved = true;
            self.own.rest();
        }
        if let Some(more) = self.own.lacks(&hold.trunk.pile) {
            let frame = crate::Frame::window(Some(self.own.id), more);
            if wire.out.space().put(&frame).is_err() {
                return Ok(wire.out.tide().full().into());
            }
            self.own.come.give(more);
        }
        Ok(pause)
    }

    fn has_moved(&mut self, _: bool) -> bool {
        use std::mem::take;
        take(&mut self.moved)
    }
}
