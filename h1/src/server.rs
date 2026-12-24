use crate::talk::{self, pipe};
use dope_manifold::io;
use sark::{head, reply};
use std::{convert, marker, net, ops};

/// the room that a usual answer needs
const ROOM: u32 = 1024;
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

/// a request whose head has come
struct Ask<'t, 's, 'w, 'a, 'd, A: sark::App<'d>, B, T> {
    site: &'t mut crate::Site<'s, 'd, A, T>,
    space: &'t mut io::Space<'w, B>,
    front: &'t mut crate::Front<'a>,
}

impl<'d, A: sark::App<'d>, B, T: io::Pace> Ask<'_, '_, '_, '_, 'd, A, B, T> {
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

impl<'d, A: sark::App<'d>, B, T: io::Pace> sark::Visit<'d, A> for Ask<'_, '_, '_, '_, 'd, A, B, T> {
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
    fn ask<B>(
        site: &mut crate::Site<'_, 'd, A, T>,
        window: &[u8],
        space: &mut io::Space<'_, B>,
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
    fn odd<'w, B>(
        site: &mut crate::Site<'_, 'd, A, T>,
        window: &'w [u8],
        space: &mut io::Space<'_, B>,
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
    fn more<B>(
        site: &mut crate::Site<'_, 'd, A, T>,
        window: &[u8],
        space: &mut io::Space<'_, B>,
        rest: &[u8],
    ) -> (crate::Went, usize) {
        let refusal = if rest.len() >= head::LIMIT {
            sark::Refusal::Head
        } else if site.is_dry {
            sark::Refusal::Slow
        } else {
            return (crate::Went::More, window.len() - rest.len());
        };
        site.stop(space, refusal)
    }

    fn gather(
        input: &mut io::Input<'_>,
        kept: &mut head::Kept,
        left: &mut crate::Body,
        is_dry: bool,
    ) -> Result<bool, sark::Refusal> {
        while left.has_body() {
            let (part, used) = left.read(input.bytes())?;
            if used == 0 {
                return if is_dry {
                    Err(sark::Refusal::Slow)
                } else {
                    Ok(false)
                };
            }
            if !part.is_empty() {
                kept.push(part)?;
            }
            input.take(used);
        }
        Ok(true)
    }

    /// what an answer still owes goes out, and into its seat only if it has to wait
    #[inline(never)]
    fn settle<I: io::Io<'d, Peer = (), Load = reply::Load>>(
        site: &mut crate::Site<'_, 'd, A, T>,
        last: (&mut bool, &mut bool),
        is_late: bool,
        mut io: I,
    ) -> io::Answer<I> {
        use dope_manifold::io::Step;
        let Some(owed) = &mut site.owed else {
            return io.rest();
        };
        match owed.turn(&mut io, site.is_dry) {
            ops::ControlFlow::Continue(None) => io.rest(),
            ops::ControlFlow::Continue(Some(flow)) => {
                site.owed = None;
                site.stay(crate::State::Flows(flow.into()));
                Self::resume(site, last, is_late, io)
            }
            ops::ControlFlow::Break(Step::Close) => io.close(),
            ops::ControlFlow::Break(step) => {
                let (state, _) = site.own.lend().keep();
                *state = site.owed.take().map(crate::State::Owes);
                io.say(step)
            }
        }
    }

    /// a message goes on where it stood
    #[inline(never)]
    fn resume<I: io::Io<'d, Peer = (), Load = reply::Load>>(
        site: &mut crate::Site<'_, 'd, A, T>,
        (is_due, is_pipe): (&mut bool, &mut bool),
        is_late: bool,
        mut io: I,
    ) -> io::Answer<I> {
        loop {
            let (state, work) = site.own.lend().keep();
            if let Some(owed) = site.owed.take() {
                *state = Some(crate::State::Owes(owed));
            }
            match state {
                None => return io.rest(),
                Some(crate::State::Owes(owed)) => match owed.turn(&mut io, site.is_dry) {
                    ops::ControlFlow::Break(step) => return io.say(step),
                    ops::ControlFlow::Continue(flow) => {
                        *state = flow.map(|flow| crate::State::Flows(flow.into()));
                    }
                },
                Some(crate::State::Left(left)) => {
                    use crate::After;
                    let sark::Host { app, ink, .. } = &mut *site.host;
                    let pen = After::LAST.pen(ink);
                    return match left.turn::<A, _>((app, work), &io, pen) {
                        Some(due) => io.wait().by(due),
                        None => io.close(),
                    };
                }
                Some(crate::State::Comes(after, kept, held, _)) => {
                    use crate::talk::whole::call;
                    let (mut input, mut space) = io.split(());
                    if let Err(stall) = space.fits(ROOM) {
                        return io.again(stall);
                    }
                    let near = if held.is_some() && kept.body().is_empty() {
                        after.left.whole(input.bytes())
                    } else {
                        None
                    };
                    let went = if let Some((near, behind)) = near {
                        let used = input.bytes().len() - behind.len();
                        after.left = crate::Body::None;
                        let went = call(site, &mut space, Some(near));
                        input.take(used);
                        went
                    } else {
                        use std::rc::Rc;
                        let kept = Rc::make_mut(kept);
                        match Self::gather(&mut input, kept, &mut after.left, site.is_dry) {
                            Ok(false) => return io.read(),
                            Ok(true) => call(site, &mut space, None),
                            Err(refusal) => site.stop(&mut space, refusal).0,
                        }
                    };
                    if went == crate::Went::Waits {
                        *is_due = !site.due.is_none();
                        return io.wait().by(site.due);
                    }
                }
                Some(crate::State::Runs(after, _)) => {
                    let mut after = *after;
                    after.ends(true);
                    site.refuse(&mut io.space(), sark::Refusal::Busy, after);
                }
                Some(crate::State::Flows(flow)) if is_late && !*is_due && flow.is_shut() => {
                    let refusal = if flow.is_slow {
                        sark::Refusal::Slow
                    } else {
                        sark::Refusal::Busy
                    };
                    site.stop(&mut io.space(), refusal);
                }
                Some(crate::State::Flows(flow)) => {
                    match flow.turn::<A, I>(&mut *site.host, work, &mut io) {
                        ops::ControlFlow::Break(pause) => {
                            *is_due = !pause.due.is_none();
                            return io.say(pause.step).by(pause.due);
                        }
                        ops::ControlFlow::Continue(Ok(owed)) => {
                            *state = owed.map(crate::State::Owes);
                        }
                        ops::ControlFlow::Continue(Err(refusal)) => {
                            site.stop(&mut io.space(), refusal);
                        }
                    }
                }
                Some(crate::State::Pipe(..)) => {
                    let host = &mut *site.host;
                    if let Some(pause) = pipe::turn::<A, I>(state, host, work, &mut io) {
                        *is_pipe = true;
                        return io.say(pause.step).by(pause.due);
                    }
                }
            }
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

    fn turn<I: io::Io<'d, Peer = (), Load = reply::Load>>(
        &mut self,
        io::Turn {
            host, work, mut io, ..
        }: io::Turn<'_, 'd, Self, I>,
    ) -> Result<io::Answer<I>, convert::Infallible> {
        use dope_manifold::keep::Work;
        use std::mem::take;
        host.ink.clock.stamp(io.now());
        let mut own = work;
        if let Work::Kept((state, work)) = &mut own
            && let Some(crate::State::Pipe(..)) = state
        {
            if let Some(pause) = pipe::turn::<A, I>(state, host, work, &mut io) {
                return Ok(io.say(pause.step).by(pause.due));
            }
            self.is_pipe = false;
        }
        let is_late = take(&mut self.is_late);
        if let Work::Kept((state, work)) = &mut own {
            if let Some(crate::State::Runs(after, kept)) = state
                && (self.is_due || !is_late)
            {
                let sark::Host { app, ink, .. } = &mut *host;
                let mut pen = after.pen(ink);
                pen.terms = kept.as_ref().and_then(|kept| kept.terms());
                match A::poll(app, work, &mut io, pen) {
                    ops::ControlFlow::Break(due) => {
                        use dope::timer::Due;
                        let due = due.unwrap_or(Due::NONE);
                        self.is_due = !due.is_none();
                        return Ok(io.wait().by(due));
                    }
                    ops::ControlFlow::Continue(sent) if sent.is_out() && after.is_over() => {
                        return Ok(io.rest());
                    }
                    ops::ControlFlow::Continue(sent) => match after.follow(sent) {
                        Some(owed) => *state = Some(crate::State::Owes(owed)),
                        None => return Ok(io.rest()),
                    },
                }
            }
            if state.is_some() {
                let last = (&mut self.is_due, &mut self.is_pipe);
                let mut site = crate::Site::new((host, own), &self.peer, &io, is_late);
                return Ok(Self::resume(&mut site, last, is_late, io));
            }
        }
        let mut site = crate::Site::new((host, own), &self.peer, &io, is_late);
        let (mut input, mut space) = io.split(());
        if input.is_empty() {
            return Ok(if io.is_ended() { io.close() } else { io.rest() });
        }
        if let Err(stall) = space.fits(ROOM) {
            return Ok(io.again(stall));
        }
        let size = input.bytes().len();
        if self.seen != 0 {
            use crate::Reader;
            let is_open = size < head::LIMIT && !site.is_dry;
            if is_open && !Reader::has_end(input.bytes(), self.seen) {
                self.seen = size;
                return Ok(io.read());
            }
            self.seen = 0;
        }
        let (went, used) = Self::ask(&mut site, input.bytes(), &mut space);
        input.take(used);
        Ok(match went {
            crate::Went::Over if site.owed.is_none() => io.rest(),
            crate::Went::Over => {
                let last = (&mut self.is_due, &mut self.is_pipe);
                Self::settle(&mut site, last, is_late, io)
            }
            crate::Went::More => {
                self.seen = size - used;
                if self.seen == 0 { io.rest() } else { io.read() }
            }
            crate::Went::Waits => {
                self.is_due = !site.due.is_none();
                io.wait().by(site.due)
            }
            crate::Went::Stays => {
                let last = (&mut self.is_due, &mut self.is_pipe);
                Self::resume(&mut site, last, is_late, io)
            }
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
