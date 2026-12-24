use crate::talk;
use dope::timer;
use dope_manifold::io;
use dope_quic::app;
use sark::reply;
use std::{net, ops};

/// a stream that has its head behind it
pub(crate) struct Later<'t, 'd, A: sark::App<'d>, I> {
    pub queue: &'t mut talk::Queue,
    pub peer: &'t Option<net::SocketAddr>,
    pub host: &'t mut sark::Host<A::Host>,
    pub work: &'t mut talk::Work<A::Held, A::Work>,
    pub hold: &'t mut app::Hold,
    pub io: I,
}

type Next<B> = ops::ControlFlow<io::Said<B>>;

impl<'d, A, I> Later<'_, 'd, A, I>
where
    A: sark::App<'d>,
    I: io::Io<'d, Peer = (), Load = reply::Load>,
{
    /// what a page goes on with when its peer is gone, and until when it waits
    pub(crate) fn rest(
        host: &mut sark::Host<A::Host>,
        work: &mut A::Work,
        io: &mut I,
        left: sark::Gone,
    ) -> Option<timer::Due> {
        use sark::reply::Offer;
        let pen = crate::Plan::bare(Offer::default(), &mut host.ink);
        left.turn::<A, _>((&mut host.app, work), io, pen)
    }

    /// until nothing stays, or until something has to come first
    pub(crate) fn go(mut self) -> crate::Result<io::Said<I::Brand>> {
        use crate::talk::Stage;
        while let Some(crate::Talk(Stage::Open(stay, _))) = self.work.0.0.take() {
            if let ops::ControlFlow::Break(said) = self.step(stay)? {
                return Ok(said);
            }
        }
        Ok(self.io.close().open())
    }

    /// what stays goes back to its place until the next turn
    fn stay(&mut self, stay: talk::State<A::Held>, said: io::Said<I::Brand>) -> Next<I::Brand> {
        self.work.0.0 = Some(crate::Talk::new(stay, said.due()));
        ops::ControlFlow::Break(said)
    }

    fn next(&mut self, stay: Option<talk::State<A::Held>>) -> Next<I::Brand> {
        self.work.0.0 = stay.map(|stay| crate::Talk::new(stay, timer::Due::NONE));
        ops::ControlFlow::Continue(())
    }

    fn step(&mut self, stay: talk::State<A::Held>) -> crate::Result<Next<I::Brand>> {
        use dope_manifold::io::Io as _;
        let (host, work, io) = (&mut *self.host, &mut self.work.1, &mut self.io);
        Ok(match stay {
            talk::State::Comes(gather) => self.gather(gather)?,
            talk::State::Runs(run) => {
                let mut pen = crate::Plan::pen(run.offer, &mut host.ink);
                pen.terms = run.kept.as_ref().and_then(|kept| kept.terms());
                match A::poll(&mut host.app, work, io, pen) {
                    ops::ControlFlow::Continue(sent) => self.next(talk::State::follow(sent)?),
                    ops::ControlFlow::Break(due) => {
                        let due = due.unwrap_or(timer::Due::NONE);
                        let said = io.wait().by(due).open();
                        self.stay(talk::State::Runs(run), said)
                    }
                }
            }
            talk::State::Holds(held) => {
                let (stay, share) = *held;
                let next = self.step(stay)?;
                self.hold(share);
                next
            }
            talk::State::Flows(mut flow) => {
                let more = (&self.queue.pile, &mut *self.hold);
                match flow.turn::<A, _>(host, work, io, more)? {
                    ops::ControlFlow::Continue(next) => self.next(next),
                    ops::ControlFlow::Break(said) => self.stay(talk::State::Flows(flow), said),
                }
            }
            talk::State::Sends(mut rest) => match io.carry((), &mut rest) {
                Ok(()) => self.next(None),
                Err(stall) => {
                    let said = io.again(stall).open();
                    self.stay(talk::State::Sends(rest), said)
                }
            },
            talk::State::Both(mut both) => match io.carry((), &mut both.0) {
                Ok(()) => self.next(Some(both.1)),
                Err(stall) => {
                    let said = io.again(stall).open();
                    self.stay(talk::State::Both(both), said)
                }
            },
            talk::State::Left(left) => match Self::rest(host, work, io, left) {
                Some(due) => {
                    let said = io.wait().by(due).open();
                    self.stay(talk::State::Left(left), said)
                }
                None => self.next(None),
            },
        })
    }

    /// the share of a body goes on with what stays, or goes back
    fn hold(&mut self, share: sark::Share) {
        let place = &mut self.work.0.0;
        *place = place.take().map(|talk| talk.hold(share));
    }

    /// more of a body, and its page when it is whole
    fn gather(&mut self, mut gather: Box<talk::Gather<A::Held>>) -> crate::Result<Next<I::Brand>> {
        use crate::talk::{Behind, Site, Went};
        use dope_manifold::{io::Io as _, keep::Work};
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
            io,
        } = self;
        let (ended, now, wake) = (io.is_ended(), io.now(), io.wake());
        if ended {
            queue.leave(hold.id);
        } else if !gather.room.is_ready(&queue.pile) {
            queue.wait(hold.id, &gather.room);
            let said = io.wait().by(gather.since.after(Room::PATIENCE)).open();
            return Ok(self.stay(talk::State::Comes(gather), said));
        }
        let mut input = io.input();
        let refusal = match gather.body.join(&mut input, ended) {
            Ok(is_last) => {
                use std::rc::Rc;
                let size = gather.body.text.len();
                let kept = Rc::make_mut(&mut gather.kept);
                match kept.push(&input.bytes()[..size]) {
                    Err(refusal) => Ok(Some(refusal)),
                    Ok(_) if is_last => Ok(gather.refusal),
                    Ok(_) => {
                        gather.body.leave(&mut input, size);
                        hold.window = gather.body.window(&gather.room);
                        let said = io.read().open();
                        return Ok(self.stay(talk::State::Comes(gather), said));
                    }
                }
            }
            Err(fault) => Err(fault.refusal()?),
        };
        let (mut input, room) = io.parts(());
        let mut site = Site::<A> {
            app: &mut host.app,
            ink: &mut host.ink,
            spare: &mut host.spare,
            peer,
            work: Work::Kept(&mut **work),
            behind: Behind {
                input: &mut input,
                ended,
            },
            now,
            wake,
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
                    room,
                    req: &req,
                    offer: gather.offer,
                    refusal,
                };
                whole.go(gather.held, kept)
            }
            Err(refusal) => site.tell(room, refusal, gather.offer),
        }?;
        host.spare.give(gather.kept);
        let next = match told {
            Went::Over | Went::More | Went::Stays => ops::ControlFlow::Continue(()),
            Went::Waits(due) => ops::ControlFlow::Break(io.wait().by(due).open()),
        };
        if let Room::Has(share) = gather.room {
            self.hold(share);
        }
        Ok(next)
    }
}
