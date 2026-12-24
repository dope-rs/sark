use crate::talk::{self, pipe};
use dope::queue;
use dope_manifold::{io, keep};
use sark::{head, reply};
use std::{convert, marker, net, ops};

/// the room that a usual answer needs
const ROOM: usize = 1024;
const WINDOW: usize = 16 << 10;

/// one connection of HTTP/1.1 to the pages of `A`, with the limits of time of `T`
pub struct Server<A, T> {
    peer: Option<net::SocketAddr>,
    seen: usize,
    is_late: bool,
    is_due: bool,
    is_pipe: bool,
    app: marker::PhantomData<fn(A, T)>,
}

/// the host, and where a message stands
type Mine<'t, 'd, A> = (
    &'t mut sark::Host<<A as sark::App<'d>>::Host>,
    keep::Work<'t, talk::Own<'d, A>>,
);

/// a request whose head has come
struct Ask<'t, 'o, 's, 'w, 'a, 'd, A: sark::App<'d>, T> {
    site: &'t mut crate::Site<'o, 's, 'd, A, T>,
    space: &'t mut queue::Space<'w>,
    front: &'t mut crate::Front<'a>,
}

impl<'d, A: sark::App<'d>, T: io::Pace> Ask<'_, '_, '_, '_, '_, 'd, A, T> {
    fn pass(self, answer: impl sark::Response) -> (crate::Went, usize) {
        use crate::Names;
        let Self { site, space, front } = self;
        match front.serve::<()>(Names::BARE, &mut ()) {
            Ok((mut after, rest)) => {
                after.ends(front.head.body.expect && after.left.has_body());
                after.skip();
                (site.refuse(space, answer, after), rest.len())
            }
            Err(crate::Short::More) => (crate::Went::More, 0),
            Err(crate::Short::Refused(refusal)) => site.stop(space, refusal),
        }
    }
}

impl<'d, A: sark::App<'d>, T: io::Pace> sark::Visit<'d, A> for Ask<'_, '_, '_, '_, '_, 'd, A, T> {
    type Out = (crate::Went, usize);

    #[inline(always)]
    fn page<P: sark::Page<'d, A>>(self, page: P) -> (crate::Went, usize) {
        self.site.page(self.space, page, self.front)
    }

    fn miss(self, refusal: sark::Refusal) -> (crate::Went, usize) {
        self.pass(refusal)
    }
}

impl<'d, A: sark::App<'d>, T: io::Pace> Server<A, T> {
    #[inline(never)]
    fn ask(
        site: &mut crate::Site<'_, '_, 'd, A, T>,
        window: &[u8],
        space: &mut queue::Space<'_>,
    ) -> (crate::Went, usize) {
        use sark::head::Found;
        let mut usual = crate::Front::usual(window);
        let front = match &mut usual {
            Some(front) => front,
            None => match Self::odd(site, window, space) {
                Ok(front) => usual.insert(front),
                Err(went) => return went,
            },
        };
        let (verb, path) = (front.head.verb, Found::Text(front.head.target.path));
        let ask = Ask {
            site: &mut *site,
            space: &mut *space,
            front,
        };
        match A::route(verb, path, ask) {
            (crate::Went::More, _) => Self::more(site, window, space, window),
            (went, left) => (went, window.len() - left),
        }
    }

    #[cold]
    #[inline(never)]
    fn odd<'w>(
        site: &mut crate::Site<'_, '_, 'd, A, T>,
        window: &'w [u8],
        space: &mut queue::Space<'_>,
    ) -> Result<crate::Front<'w>, (crate::Went, usize)> {
        let text = crate::Front::begin(window);
        let mut front = match crate::Front::other(text) {
            Ok(front) => front,
            Err(crate::Short::More) => return Err(Self::more(site, window, space, text)),
            Err(crate::Short::Refused(refusal)) => {
                return Err((site.stop(space, refusal).0, window.len()));
            }
        };
        if front.head.target.path != b"*" {
            return Ok(front);
        }
        let ask = Ask {
            site: &mut *site,
            space: &mut *space,
            front: &mut front,
        };
        Err(match ask.pass(()) {
            (crate::Went::More, _) => Self::more(site, window, space, window),
            (went, left) => (went, window.len() - left),
        })
    }

    #[cold]
    fn more(
        site: &mut crate::Site<'_, '_, 'd, A, T>,
        window: &[u8],
        space: &mut queue::Space<'_>,
        rest: &[u8],
    ) -> (crate::Went, usize) {
        let refusal = if rest.len() >= head::LIMIT {
            sark::Refusal::Head
        } else if site.is_dry() {
            sark::Refusal::Slow
        } else {
            return (crate::Went::More, window.len() - rest.len());
        };
        site.stop(space, refusal)
    }

    /// takes what has come of a body: is it whole
    #[inline(always)]
    fn gather(
        input: &mut io::Input<'_>,
        kept: &mut head::Kept,
        left: &mut crate::Body,
        is_dry: bool,
    ) -> Result<bool, sark::Refusal> {
        let mut used = 0;
        let said = loop {
            if !left.has_body() {
                break Ok(true);
            }
            match left.read(&input.bytes()[used..]) {
                Ok((_, 0)) if is_dry => break Err(sark::Refusal::Slow),
                Ok((_, 0)) => break Ok(false),
                Ok((part, count)) => {
                    if !part.is_empty()
                        && let Err(refusal) = kept.push(part)
                    {
                        break Err(refusal);
                    }
                    used += count;
                }
                Err(refusal) => break Err(refusal),
            }
        };
        input.take(used);
        said
    }

    /// what an answer still owes goes out, and into its seat only if it has to wait
    #[inline(never)]
    fn settle<'w, O: io::Out<'w, reply::Load>>(
        &mut self,
        (host, mut own): Mine<'_, 'd, A>,
        mut owed: talk::Owed,
        is_late: bool,
        wire: &mut io::Io<'w, 'd, O>,
    ) -> io::Pause {
        let is_dry = is_late || wire.seen.ended;
        match owed.turn(wire, is_dry) {
            ops::ControlFlow::Continue(None) => io::Step::Rest.into(),
            ops::ControlFlow::Continue(Some(flow)) => {
                let (state, _) = own.lend().keep();
                *state = Some(crate::State::Flows(flow.into()));
                self.resume((host, own), is_late, wire)
            }
            ops::ControlFlow::Break(io::Step::Close) => io::Step::Close.into(),
            ops::ControlFlow::Break(step) => {
                let (state, _) = own.keep();
                *state = Some(crate::State::Owes(owed));
                step.into()
            }
        }
    }

    /// a message goes on where it stood
    #[inline(never)]
    fn resume<'w, O: io::Out<'w, reply::Load>>(
        &mut self,
        (host, mut own): Mine<'_, 'd, A>,
        is_late: bool,
        wire: &mut io::Io<'w, 'd, O>,
    ) -> io::Pause {
        loop {
            use crate::After;
            let is_dry = is_late || wire.seen.ended;
            let (state, work) = own.lend().keep();
            let (refusal, after) = match state {
                None => return io::Step::Rest.into(),
                Some(crate::State::Owes(owed)) => match owed.turn(wire, is_dry) {
                    ops::ControlFlow::Break(step) => return step.into(),
                    ops::ControlFlow::Continue(flow) => {
                        *state = flow.map(|flow| crate::State::Flows(flow.into()));
                        continue;
                    }
                },
                Some(crate::State::Left(left)) => {
                    let sark::Host { app, ink, .. } = &mut *host;
                    let pen = After::LAST.pen(ink);
                    return match left.turn::<A>((app, work), wire.seen, pen) {
                        Some(due) => io::Step::Wait.by(due),
                        None => io::Step::Close.into(),
                    };
                }
                Some(crate::State::Comes(after, kept, held, _)) => {
                    if wire.out.space().spare() < ROOM {
                        return wire.out.tide().full().into();
                    }
                    let near = if held.is_some() && kept.body().is_empty() {
                        after.left.whole(wire.input.bytes())
                    } else {
                        None
                    };
                    let came = if let Some((near, behind)) = near {
                        after.left = crate::Body::None;
                        Ok((Some(near), wire.input.bytes().len() - behind.len()))
                    } else {
                        use std::rc::Rc;
                        let kept = Rc::make_mut(kept);
                        match Self::gather(&mut wire.input, kept, &mut after.left, is_dry) {
                            Ok(false) => return io::Step::Read.into(),
                            Ok(true) => Ok((None, 0)),
                            Err(refusal) => Err(refusal),
                        }
                    };
                    match came {
                        Err(refusal) => (refusal, After::LAST),
                        Ok((near, used)) => {
                            use crate::talk::whole::call;
                            let mine = (&mut *host, own.lend());
                            let mut site =
                                crate::Site::<A, T>::new(mine, &self.peer, &wire.seen, is_late);
                            let went = call(&mut site, &mut wire.out.space(), near);
                            wire.input.take(used);
                            if went == crate::Went::Waits {
                                self.is_due = !site.due.is_none();
                                return io::Step::Wait.by(site.due);
                            }
                            if site.owed.is_none() {
                                return io::Step::Rest.into();
                            }
                            site.keep();
                            continue;
                        }
                    }
                }
                Some(crate::State::Runs(after, _)) => {
                    let mut after = *after;
                    after.ends(true);
                    (sark::Refusal::Busy, after)
                }
                Some(crate::State::Flows(flow)) if is_late && !self.is_due && flow.is_shut() => {
                    let refusal = if flow.is_slow {
                        sark::Refusal::Slow
                    } else {
                        sark::Refusal::Busy
                    };
                    (refusal, After::LAST)
                }
                Some(crate::State::Flows(flow)) => match flow.turn::<A, O>(host, work, wire) {
                    ops::ControlFlow::Break(pause) => {
                        self.is_due = !pause.due.is_none();
                        return pause;
                    }
                    ops::ControlFlow::Continue(Ok(owed)) => {
                        *state = owed.map(crate::State::Owes);
                        continue;
                    }
                    ops::ControlFlow::Continue(Err(refusal)) => (refusal, After::LAST),
                },
                Some(crate::State::Pipe(..)) => {
                    if let Some(pause) = pipe::turn::<A, O>(state, host, work, wire) {
                        self.is_pipe = true;
                        return pause;
                    }
                    continue;
                }
            };
            let mine = (&mut *host, own.lend());
            let mut site = crate::Site::<A, T>::new(mine, &self.peer, &wire.seen, is_late);
            site.refuse(&mut wire.out.space(), refusal, after);
            site.keep();
        }
    }
}

impl<'d, A: sark::App<'d>, T: io::Pace> io::Protocol<'d> for Server<A, T> {
    type Host = sark::Host<A::Host>;
    type Hold = ();
    type Work = talk::Own<'d, A>;
    type Load = reply::Load;
    type Error = convert::Infallible;

    const RX: usize = WINDOW;
    const TX: usize = WINDOW;
    const DUPLEX: bool = false;
    const FIRST: bool = false;

    fn open(_: &mut Self::Host, (): &mut (), from: io::Origin) -> Self {
        Self {
            peer: from.peer.map(|peer| peer.into_std()),
            seen: 0,
            is_late: false,
            is_due: false,
            is_pipe: false,
            app: marker::PhantomData,
        }
    }

    fn turn<'w, O: io::Out<'w, reply::Load>>(
        &mut self,
        io::Turn {
            host,
            work,
            io: wire,
            ..
        }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, convert::Infallible> {
        use std::mem::take;
        host.ink.clock.stamp(wire.seen.now);
        let mut own = work;
        if let keep::Work::Kept((state, work)) = &mut own
            && let Some(crate::State::Pipe(..)) = state
        {
            if let Some(pause) = pipe::turn::<A, O>(state, host, work, wire) {
                return Ok(pause);
            }
            self.is_pipe = false;
        }
        let is_late = take(&mut self.is_late);
        if let keep::Work::Kept((state, work)) = &mut own {
            if let Some(crate::State::Runs(after, kept)) = state
                && (self.is_due || !is_late)
            {
                use sark::{Seat, reply::Out};
                let sark::Host { app, ink, .. } = &mut *host;
                let mut pen = after.pen(ink);
                pen.terms = kept.as_ref().and_then(|kept| kept.terms());
                let seat = Seat {
                    work,
                    now: wire.seen.now,
                    wake: wire.seen.wake(),
                };
                match A::poll(app, seat, Out::new(pen, wire.out.space())) {
                    ops::ControlFlow::Break(due) => {
                        use dope::timer::Due;
                        let due = due.unwrap_or(Due::NONE);
                        self.is_due = !due.is_none();
                        return Ok(io::Step::Wait.by(due));
                    }
                    ops::ControlFlow::Continue(sent) if sent.is_out() && after.is_over() => {
                        return Ok(io::Step::Rest.into());
                    }
                    ops::ControlFlow::Continue(sent) => match after.follow(sent) {
                        Some(owed) => *state = Some(crate::State::Owes(owed)),
                        None => return Ok(io::Step::Rest.into()),
                    },
                }
            }
            if state.is_some() {
                return Ok(self.resume((host, own), is_late, wire));
            }
        }
        if wire.input.is_empty() {
            let step = if wire.seen.ended {
                io::Step::Close
            } else {
                io::Step::Rest
            };
            return Ok(step.into());
        }
        let mut space = wire.out.space();
        if space.spare() < ROOM {
            return Ok(wire.out.tide().full().into());
        }
        let mut site = crate::Site::<A, T>::new((host, own), &self.peer, &wire.seen, is_late);
        let size = wire.input.bytes().len();
        if self.seen != 0 {
            use crate::Reader;
            let is_open = size < head::LIMIT && !site.is_dry();
            if is_open && !Reader::has_end(wire.input.bytes(), self.seen) {
                self.seen = size;
                return Ok(io::Step::Read.into());
            }
            self.seen = 0;
        }
        let (went, used) = Self::ask(&mut site, wire.input.bytes(), &mut space);
        wire.input.take(used);
        let crate::Site {
            host,
            own,
            due,
            owed,
            ..
        } = site;
        Ok(match went {
            crate::Went::Over => match owed {
                None => io::Step::Rest.into(),
                Some(owed) => self.settle((host, own), owed, is_late, wire),
            },
            crate::Went::More => {
                self.seen = size - used;
                let step = if self.seen == 0 {
                    io::Step::Rest
                } else {
                    io::Step::Read
                };
                step.into()
            }
            crate::Went::Waits => {
                self.is_due = !due.is_none();
                io::Step::Wait.by(due)
            }
            crate::Went::Stays => self.resume((host, own), is_late, wire),
        })
    }

    fn lost(
        &mut self,
        (): &mut (),
        (state, work): &mut Self::Work,
        host: &mut Self::Host,
    ) -> ops::ControlFlow<()> {
        self.is_pipe = false;
        if !matches!(state, Some(crate::State::Left(_))) {
            use sark::Gone;
            *state = Gone::new::<A, T>(&mut host.app, work).map(crate::State::Left);
        }
        match state {
            Some(_) => ops::ControlFlow::Continue(()),
            None => ops::ControlFlow::Break(()),
        }
    }

    fn is_duplex(&self) -> bool {
        self.is_pipe
    }

    fn late(&mut self, work: Option<&mut Self::Work>) -> ops::ControlFlow<()> {
        self.is_late = work.is_some();
        match work {
            Some(_) => ops::ControlFlow::Continue(()),
            None => ops::ControlFlow::Break(()),
        }
    }
}
