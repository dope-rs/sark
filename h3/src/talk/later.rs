use crate::talk;
use dope::timer;
use dope_manifold::io;
use dope_quic::app;
use sark::reply;
use std::{net, ops};

/// a stream that has its head behind it
pub(crate) struct Later<'t, 'w, 'd, A: sark::App<'d>, O> {
    pub queue: &'t mut talk::Queue,
    pub peer: &'t Option<net::SocketAddr>,
    pub host: &'t mut sark::Host<A::Host>,
    pub work: &'t mut talk::Work<A::Held, A::Work>,
    pub hold: &'t mut app::Hold,
    pub wire: &'t mut io::Io<'w, 'd, O>,
}

type Next = ops::ControlFlow<io::Pause>;

impl<'w, 'd, A: sark::App<'d>, O: io::Out<'w, reply::Owed>> Later<'_, 'w, 'd, A, O> {
    /// until nothing stays, or until something has to come first
    pub(crate) fn go(mut self) -> crate::Result<io::Pause> {
        use crate::talk::Stage;
        while let Some(crate::Talk(Stage::Open(stay, _))) = self.work.0.0.take() {
            if let ops::ControlFlow::Break(pause) = self.step(stay)? {
                return Ok(pause);
            }
        }
        Ok(io::Step::Close.into())
    }

    /// what stays goes back to its place until the next turn
    fn stay(&mut self, stay: talk::State<A::Held>, pause: io::Pause) -> Next {
        self.work.0.0 = Some(crate::Talk::new(stay, pause.due));
        ops::ControlFlow::Break(pause)
    }

    fn next(&mut self, stay: Option<talk::State<A::Held>>) -> Next {
        self.work.0.0 = stay.map(|stay| crate::Talk::new(stay, timer::Due::NONE));
        ops::ControlFlow::Continue(())
    }

    fn step(&mut self, stay: talk::State<A::Held>) -> crate::Result<Next> {
        use dope_manifold::io::Text;
        let (host, work, wire) = (&mut *self.host, &mut self.work.1, &mut *self.wire);
        Ok(match stay {
            talk::State::Comes(gather) => self.gather(gather)?,
            talk::State::Runs(run) => {
                use crate::Plan;
                use sark::{
                    Seat,
                    reply::{Out, Sent},
                };
                let seen = &wire.seen;
                let mut pen = Plan::pen(run.offer, &mut host.ink, seen);
                pen.terms = run.kept.as_ref().and_then(|kept| kept.terms());
                let seat = Seat { work, seen };
                let sent = match A::poll(&mut host.app, seat, Out::new(pen, &mut wire.out)) {
                    ops::ControlFlow::Continue(Sent::Busy) => {
                        use sark::{Refusal, Response as _};
                        let pen = Plan::bare(run.offer, &mut host.ink, seen);
                        Refusal::Busy.send(Out::new(pen, wire.out.space()))
                    }
                    ops::ControlFlow::Continue(sent) => sent,
                    ops::ControlFlow::Break(due) => {
                        let due = due.unwrap_or(timer::Due::NONE);
                        return Ok(self.stay(talk::State::Runs(run), io::Step::Wait.by(due)));
                    }
                };
                self.next(talk::State::follow(sent)?)
            }
            talk::State::Holds(held) => {
                let (stay, share) = *held;
                let next = self.step(stay)?;
                self.hold(share);
                next
            }
            talk::State::Flows(mut flow) => {
                let more = (&self.queue.pile, &mut *self.hold);
                match flow.turn::<A, O>(host, work, wire, more)? {
                    ops::ControlFlow::Continue(next) => self.next(next),
                    ops::ControlFlow::Break(pause) => self.stay(talk::State::Flows(flow), pause),
                }
            }
            talk::State::Sends(mut rest) => match wire.out.send(Text::Load(&mut rest)) {
                Ok(()) => self.next(None),
                Err(step) => self.stay(talk::State::Sends(rest), step.into()),
            },
            talk::State::Both(mut both) => match wire.out.send(Text::Load(&mut both.0)) {
                Ok(()) => self.next(Some(both.1)),
                Err(step) => self.stay(talk::State::Both(both), step.into()),
            },
            // its turns are played without a peer
            talk::State::Left(_) => self.next(None),
        })
    }

    /// the share of a body goes on with what stays, or goes back
    fn hold(&mut self, share: sark::Share) {
        let place = &mut self.work.0.0;
        *place = place.take().map(|talk| talk.hold(share));
    }

    /// more of a body, and its page when it is whole
    fn gather(&mut self, mut gather: Box<talk::Gather<A::Held>>) -> crate::Result<Next> {
        use crate::talk::{Site, Went};
        use dope_manifold::{io::Seen, keep::Work};
        use sark::{
            Room,
            request::{Body, Request},
        };
        let Self {
            queue,
            peer,
            host,
            work,
            hold,
            wire,
        } = self;
        let Seen { ended, now, .. } = wire.seen;
        if ended {
            queue.leave(hold.id);
        } else if !gather.room.is_ready(&queue.pile) {
            queue.wait(hold.id, &gather.room);
            let due = gather.since.after(Room::PATIENCE);
            return Ok(self.stay(talk::State::Comes(gather), io::Step::Wait.by(due)));
        }
        let refusal = match gather.body.join(&mut wire.input, ended) {
            Ok(is_last) => {
                use sark::head::Kept;
                let size = gather.body.text.len();
                let part = gather.body.leave(&mut wire.input, size);
                match Kept::push(&mut gather.kept, (&wire.seen, &wire.input), part) {
                    Err(refusal) => Ok(Some(refusal)),
                    Ok(()) if is_last => Ok(gather.refusal),
                    Ok(()) => {
                        hold.window = gather.body.window(&gather.room);
                        return Ok(self.stay(talk::State::Comes(gather), io::Step::Read.into()));
                    }
                }
            }
            Err(fault) => Err(fault.refusal()?),
        };
        let mut site = Site::<A> {
            app: &mut host.app,
            ink: &mut host.ink,
            spare: &mut host.spare,
            peer,
            work: Work::Kept(&mut **work),
            seen: &wire.seen,
            input: &mut wire.input,
        };
        let kept = &gather.kept;
        let head = kept.head();
        let body = Body::from(kept).after(now.since(gather.since));
        let req = Request::new(&head, body, peer);
        let told = match refusal {
            Ok(refusal) => {
                use crate::talk::Whole;
                let whole = Whole {
                    site: &mut site,
                    out: &mut wire.out,
                    req: &req,
                    offer: gather.offer,
                    refusal,
                };
                whole.go(gather.held, kept)
            }
            Err(refusal) => site.tell(&mut wire.out, refusal, gather.offer),
        }?;
        host.spare.give(gather.kept);
        let next = match told {
            Went::Over | Went::More | Went::Stays => ops::ControlFlow::Continue(()),
            Went::Waits(due) => ops::ControlFlow::Break(io::Step::Wait.by(due)),
        };
        if let Room::Has(share) = gather.room {
            self.hold(share);
        }
        Ok(next)
    }
}
