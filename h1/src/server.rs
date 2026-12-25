use crate::talk::{self, pipe};
use dope::{queue, timer};
use dope_manifold::{io, keep};
use sark::{head, reply};
use std::{convert, marker, net, ops};

/// the room that a usual answer needs
const ROOM: usize = 1024;
const WINDOW: usize = 16 << 10;

/// whose clock runs while a connection waits
#[derive(Clone, Copy, PartialEq, Eq)]
enum Clock {
    /// that of its page, which wants to go on then
    Page,
    /// a limit of the wire
    Wire,
}

impl From<timer::Due> for Clock {
    fn from(due: timer::Due) -> Self {
        if due.is_none() {
            Self::Wire
        } else {
            Self::Page
        }
    }
}

/// what is known of the next head
#[derive(Clone, Copy)]
enum Next {
    /// nothing, as of nearly every one
    Usual,
    /// so much of it has come without its end
    Part(u32),
    /// the same of the first under TLS, whose answer says where HTTP/3 is
    First(u32),
}

impl Next {
    const fn new(seen: usize, is_first: bool) -> Self {
        match seen as u32 {
            seen if is_first => Self::First(seen),
            0 => Self::Usual,
            seen => Self::Part(seen),
        }
    }
}

/// one connection of HTTP/1.1 to the pages of `A`, with the limits of time of `T`
pub struct Server<A, T> {
    peer: Option<net::SocketAddr>,
    next: Next,
    clock: Clock,
    /// a limit of the wire is over
    is_late: bool,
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
    fn ask<const FIRST: bool>(
        site: &mut crate::Site<'_, '_, 'd, A, T>,
        window: &[u8],
        space: &mut queue::Space<'_>,
    ) -> (crate::Went, usize) {
        use sark::head::Found;
        let mut usual = if FIRST {
            None
        } else {
            crate::Front::usual(window)
        };
        let front = match &mut usual {
            Some(front) => front,
            None => match Self::odd::<FIRST>(site, window, space) {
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
    fn odd<'w, const FIRST: bool>(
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
        front.said = {
            use crate::Said;
            front.said.with(Said::ALT.on(FIRST))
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

    /// what an answer still owes goes out, and into its seat only if it has to wait
    #[inline(never)]
    fn settle<'w, O: io::Out<'w, reply::Owed>>(
        &mut self,
        (host, mut own): Mine<'_, 'd, A>,
        mut owed: talk::Owed,
        is_late: bool,
        wire: &mut io::Io<'w, 'd, O>,
    ) -> io::Pause {
        let is_dry = is_late || wire.seen.ended;
        match owed.turn(&mut host.ink, wire, is_dry) {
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
    fn resume<'w, O: io::Out<'w, reply::Owed>>(
        &mut self,
        (host, mut own): Mine<'_, 'd, A>,
        mut is_late: bool,
        wire: &mut io::Io<'w, 'd, O>,
    ) -> io::Pause {
        loop {
            use crate::After;
            let is_dry = is_late || wire.seen.ended;
            let (state, work) = own.lend().keep();
            let (refusal, after) = match state {
                None => return io::Step::Rest.into(),
                Some(crate::State::Owes(owed)) => match owed.turn(&mut host.ink, wire, is_dry) {
                    ops::ControlFlow::Break(step) => return step.into(),
                    ops::ControlFlow::Continue(flow) => {
                        *state = flow.map(|flow| crate::State::Flows(flow.into()));
                        continue;
                    }
                },
                Some(crate::State::Left(left)) => {
                    let sark::Host { app, ink, .. } = &mut *host;
                    let pen = After::LAST.pen(ink, &wire.seen);
                    return match left.turn::<A>((app, work), wire.seen, pen) {
                        Some(due) => io::Step::Wait.by(due),
                        None => io::Step::Close.into(),
                    };
                }
                Some(crate::State::Comes(after, kept, ..)) => {
                    use dope_manifold::io::Joined;
                    if wire.input.is_empty() && !is_dry {
                        after.tell(&wire.seen);
                        return io::Step::Read.into();
                    }
                    if wire.out.space().spare() < ROOM && wire.out.widen(&wire.seen).is_err() {
                        return wire.out.tide().full().into();
                    }
                    let mut came = Joined::default();
                    let most = kept.spare() as u64;
                    let joined = after.left.join(&mut wire.input, &mut came, most);
                    let all = wire.input.take(came.end()).unwrap_or_default();
                    let near = (&all[..came.len()], &wire.input);
                    if let Err(refusal) = joined {
                        (refusal, After::LAST)
                    } else if after.left.has_body() {
                        use crate::talk::whole::add;
                        match add(kept, near, &wire.seen).err() {
                            Some(refusal) => (refusal, After::LAST),
                            None if is_dry => (sark::Refusal::Slow, After::LAST),
                            None => {
                                after.tell(&wire.seen);
                                return io::Step::Read.into();
                            }
                        }
                    } else {
                        use crate::talk::whole::call;
                        let mine = (&mut *host, own.lend());
                        let mut site =
                            crate::Site::<A, T>::new(mine, &self.peer, &wire.seen, is_late);
                        match call(&mut site, &mut wire.out.space(), near) {
                            crate::Went::Waits => {
                                self.clock = site.due.into();
                                return io::Step::Wait.by(site.due);
                            }
                            crate::Went::Stays => is_late = false,
                            _ if site.owed.is_none() => return io::Step::Rest.into(),
                            _ => site.keep(),
                        }
                        continue;
                    }
                }
                Some(crate::State::Runs(after, _)) => {
                    let mut after = *after;
                    after.ends(true);
                    (sark::Refusal::Busy, after)
                }
                Some(crate::State::Flows(flow)) if is_late && flow.is_shut() => {
                    let refusal = if flow.is_slow {
                        sark::Refusal::Slow
                    } else {
                        sark::Refusal::Busy
                    };
                    (refusal, After::LAST)
                }
                Some(crate::State::Flows(flow)) => {
                    self.clock = Clock::Wire;
                    match flow.turn::<A, O>(host, work, wire) {
                        ops::ControlFlow::Break(pause) => {
                            self.clock = pause.due.into();
                            return pause;
                        }
                        ops::ControlFlow::Continue(Ok(owed)) => {
                            *state = owed.map(crate::State::Owes);
                            continue;
                        }
                        ops::ControlFlow::Continue(Err(refusal)) => (refusal, After::LAST),
                    }
                }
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
    type Load = reply::Owed;
    type Error = convert::Infallible;

    const RX: usize = WINDOW;
    const TX: usize = WINDOW;
    const DUPLEX: bool = false;
    const FIRST: bool = false;

    fn open(host: &mut Self::Host, (): &mut (), from: io::Origin) -> Self {
        let is_safe = const { A::ALT } && from.alpn.is_some();
        Self {
            peer: from.peer.map(|peer| peer.into_std()),
            next: Next::new(0, is_safe && host.ink.clock.alt.is_some()),
            clock: Clock::Wire,
            is_late: false,
            is_pipe: false,
            app: marker::PhantomData,
        }
    }

    fn turn<'w, O: io::Out<'w, reply::Owed>>(
        &mut self,
        io::Turn {
            host,
            work,
            io: wire,
            ..
        }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, convert::Infallible> {
        host.ink.clock.stamp(wire.seen.now);
        let mut own = work;
        if let keep::Work::Kept((state, work)) = &mut own
            && let Some(crate::State::Pipe(..)) = state
        {
            while let Some(pause) = pipe::turn::<A, O>(state, host, work, wire) {
                if pause.step != io::Step::Room || wire.out.widen(&wire.seen).is_err() {
                    return Ok(pause);
                }
            }
            self.is_pipe = false;
        }
        let is_late = {
            use std::mem::take;
            take(&mut self.is_late)
        };
        if let keep::Work::Kept((state, work)) = &mut own {
            if let Some(crate::State::Runs(after, kept)) = state
                && !is_late
            {
                use sark::{Seat, reply::Out};
                self.clock = Clock::Wire;
                let sark::Host { app, ink, .. } = &mut *host;
                let mut pen = after.pen(ink, &wire.seen);
                pen.terms = kept.as_ref().and_then(|kept| kept.terms());
                let seat = Seat {
                    work,
                    seen: &wire.seen,
                };
                match A::poll(app, seat, Out::new(pen, wire.out.space())) {
                    ops::ControlFlow::Break(due) => {
                        let due = due.unwrap_or(timer::Due::NONE);
                        self.clock = due.into();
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
            if wire.out.widen(&wire.seen).is_err() {
                return Ok(wire.out.tide().full().into());
            }
            space = wire.out.space();
        }
        let mut site = crate::Site::<A, T>::new((host, own), &self.peer, &wire.seen, is_late);
        let size = wire.input.bytes().len();
        let mut is_first = false;
        if let Next::Part(seen) | Next::First(seen) = self.next {
            use crate::Reader;
            is_first = matches!(self.next, Next::First(_));
            let is_open = seen != 0 && size < head::LIMIT && !site.is_dry();
            if is_open && !Reader::has_end(wire.input.bytes(), seen as usize) {
                self.next = Next::new(size, is_first);
                return Ok(io::Step::Read.into());
            }
            self.next = Next::Usual;
        }
        let (went, used) = if const { A::ALT } && is_first {
            Self::ask::<true>(&mut site, wire.input.bytes(), &mut space)
        } else {
            Self::ask::<false>(&mut site, wire.input.bytes(), &mut space)
        };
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
                let seen = size - used;
                self.next = Next::new(seen, is_first);
                let step = if seen == 0 {
                    io::Step::Rest
                } else {
                    io::Step::Read
                };
                step.into()
            }
            crate::Went::Waits => {
                self.clock = due.into();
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
        self.is_late = work.is_some() && self.clock == Clock::Wire;
        match work {
            Some(_) => ops::ControlFlow::Continue(()),
            None => ops::ControlFlow::Break(()),
        }
    }
}
