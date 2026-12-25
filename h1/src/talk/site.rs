use crate::talk;
use dope::{queue, timer};
use dope_manifold::{io, keep};
use sark::{head, reply, request};
use std::{marker, net, ops, rc};

/// what one turn lends to a message: `'t` to write on, `'s` to look at
pub(crate) struct Site<'t, 's, 'd, A: sark::App<'d>, T> {
    pub(crate) host: &'t mut sark::Host<A::Host>,
    pub(crate) own: keep::Work<'t, talk::Own<'d, A>>,
    pub(crate) peer: &'s Option<net::SocketAddr>,
    pub(crate) seen: &'s io::Seen<'s, 'd>,
    pub(crate) due: timer::Due,
    pub(crate) is_late: bool,
    /// what the answer has left to do, once its page is done
    pub(crate) owed: Option<talk::Owed>,
    pub(crate) pace: marker::PhantomData<T>,
}

/// what has become of a message whose page was asked
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Went {
    /// its page is done, what is left to do its site says
    Over,
    /// its state says how it goes on
    Stays,
    /// its page waits
    Waits,
    /// its head is not whole
    More,
}

impl<'t, 's, 'd, A: sark::App<'d>, T> Site<'t, 's, 'd, A, T> {
    #[inline(always)]
    pub(crate) fn new(
        (host, own): (
            &'t mut sark::Host<A::Host>,
            keep::Work<'t, talk::Own<'d, A>>,
        ),
        peer: &'s Option<net::SocketAddr>,
        seen: &'s io::Seen<'s, 'd>,
        is_late: bool,
    ) -> Self {
        Self {
            host,
            own,
            peer,
            seen,
            due: timer::Due::NONE,
            is_late,
            owed: None,
            pace: marker::PhantomData,
        }
    }

    /// nothing more comes: the time is over or the peer has ended
    pub(crate) const fn is_dry(&self) -> bool {
        self.is_late || self.seen.ended
    }
}

impl<'d, A: sark::App<'d>, T: io::Pace> Site<'_, '_, 'd, A, T> {
    pub(crate) fn stay(&mut self, state: crate::State<A::Held>) {
        let (place, _) = self.own.lend().keep();
        *place = Some(state);
    }

    /// what its answer still owes is its state from here on
    pub(crate) fn keep(mut self) {
        if let Some(owed) = self.owed.take() {
            self.stay(crate::State::Owes(owed));
        }
    }

    /// calls a page whose request has just come
    #[inline(never)]
    pub(crate) fn page<P>(
        &mut self,
        space: &mut queue::Space<'_>,
        page: P,
        front: &mut crate::Front<'_>,
    ) -> (Went, usize)
    where
        P: sark::Page<'d, A>,
    {
        use crate::Short;
        use sark::{Around as _, head::Fields as _, request::Entries};
        let shape = P::SHAPE;
        let link;
        let mut asks = Entries::new(front.head.target.query).fill::<P::Asks<'_>>();
        let (mut after, mut rest) = match front.ask::<A, P>(&mut asks) {
            Ok(read) => read,
            Err(Short::More) => return (Went::More, 0),
            Err(Short::Refused(refusal)) => return self.stop(space, refusal),
        };
        let head = &front.head;
        let has_body = after.left.has_body();
        let is_asked = has_body && head.body.expect;
        let mut echo = None;
        let mut req = request::Request::new(head, request::Body::NONE, self.peer);
        if let Err(refusal) =
            A::Around::admit::<P>(&mut self.host.app, &req, has_body, self.seen.now)
        {
            after.ends(is_asked);
            after.skip();
            return (self.deny::<P>(space, &req, refusal, &after), rest.len());
        }
        after.packs = shape.packs;
        if shape.terms || shape.packs {
            after.accept = head.accept;
        }
        let is_ours = has_body && !shape.reads;
        if is_ours && shape.body.is_none() {
            after.ends(is_asked);
            after.skip();
        } else if is_ours {
            if is_asked {
                use crate::talk::CONTINUE;
                after.ends(space.put(CONTINUE).is_err());
            }
            let came = rest.len();
            let Some((near, behind)) = after.left.whole(rest) else {
                let held = if P::HOLDS {
                    <P::Asks<'_>>::hold(asks).and_then(|held| page.hold(held))
                } else {
                    None
                };
                self.later(head, (after, held), shape.most);
                return (Went::Stays, came);
            };
            (after.left, rest) = (crate::Body::None, behind);
            if near.len() > shape.most {
                return self.stop(space, sark::Refusal::Large);
            }
            if P::ECHOES && near.len() + rest.len() == came {
                echo = Some(crate::Echo::new(near));
            }
            req.body = request::Body::new(near);
        }
        link = self.link::<P>();
        req.link = link.as_ref();
        let echo = echo.as_ref();
        let went = match self.call::<P>(space, page, &req, asks, (&after, echo)) {
            ops::ControlFlow::Continue(sent) => {
                if let Some(link) = link {
                    self.host.links.put(link);
                }
                if let Some(size) = echo.and_then(|echo| echo.size()) {
                    let went = self.leave(sent, &after.back(size));
                    return (went, rest.len() + size);
                }
                self.leave(sent, &after)
            }
            ops::ControlFlow::Break(wait) => self.goes::<P>(wait, (after, is_asked), link.as_ref()),
        };
        (went, rest.len())
    }

    /// what a page that writes its answer itself shares with its wire
    pub(crate) fn link<P: sark::Page<'d, A>>(&mut self) -> Option<rc::Rc<sark::Link>> {
        if const { !P::SHAPE.writes } {
            return None;
        }
        use sark::reply::Wire;
        let mut link = sark::Link::new(Wire::One, P::SHAPE.most);
        link.read = T::READ;
        Some(self.host.links.take(link))
    }

    /// a page that has not answered yet: it reads and writes itself, or its wait has an end
    fn goes<P: sark::Page<'d, A>>(
        &mut self,
        wait: sark::Wait,
        (after, is_asked): (crate::After, bool),
        link: Option<&rc::Rc<sark::Link>>,
    ) -> Went {
        if const { !P::SHAPE.has_flow() } {
            return self.wait(wait, after);
        }
        let (shape, link) = (P::SHAPE, link.cloned());
        let state = match link {
            Some(link) if shape.pipes && !after.left.has_body() => crate::State::Pipe(after, link),
            link => {
                use crate::talk::Flow;
                let room = shape.reads.then_some(shape.most as u64);
                let flow = Flow::new(after, link, (room, is_asked && shape.reads));
                crate::State::Flows(flow.into())
            }
        };
        self.stay(state);
        Went::Stays
    }

    /// calls a page whose request has waited for its body
    pub(crate) fn again<'a, P>(
        &mut self,
        space: &mut queue::Space<'_>,
        page: P,
        (req, asks): (
            &request::Request<'a>,
            <P::Asks<'a> as head::Fields<'a>>::Slots,
        ),
        after: crate::After,
    ) -> Went
    where
        P: sark::Page<'d, A>,
    {
        match self.call::<P>(space, page, req, asks, (&after, None)) {
            ops::ControlFlow::Continue(sent) => self.leave(sent, &after),
            ops::ControlFlow::Break(wait) => self.goes::<P>(wait, (after, false), req.link),
        }
    }

    /// the page goes on when what it waits for has come
    fn wait(&mut self, wait: sark::Wait, after: crate::After) -> Went {
        self.due = wait.due;
        self.stay(crate::State::Runs(after, wait.kept));
        Went::Waits
    }

    /// the body is not all here: the page goes on when it is
    fn later(
        &mut self,
        front: &head::Head<'_>,
        (after, held): (crate::After, Option<A::Held>),
        most: usize,
    ) {
        use sark::head::Kept;
        let spare = &mut self.host.spare;
        let kept = match held {
            Some(_) => spare.body(most),
            None => spare.take(Kept::came(front, most, self.seen)),
        };
        self.stay(crate::State::Comes(after, kept, held, self.seen.now));
    }

    /// what a message still owes when it has its answer
    #[inline(always)]
    fn leave(&mut self, sent: reply::Sent, after: &crate::After) -> Went {
        if !sent.is_out() || !after.is_over() {
            self.owes(sent, after);
        }
        Went::Over
    }

    #[inline(never)]
    fn owes(&mut self, sent: reply::Sent, after: &crate::After) {
        self.owed = after.follow(sent);
    }

    #[cold]
    pub(crate) fn stop(
        &mut self,
        space: &mut queue::Space<'_>,
        refusal: sark::Refusal,
    ) -> (Went, usize) {
        (self.refuse(space, refusal, crate::After::LAST), 0)
    }

    #[inline(always)]
    fn call<'a, P>(
        &mut self,
        space: &mut queue::Space<'_>,
        page: P,
        req: &request::Request<'a>,
        asks: <P::Asks<'a> as head::Fields<'a>>::Slots,
        (after, echo): (&crate::After, Option<&crate::Echo<'_>>),
    ) -> ops::ControlFlow<sark::Wait, reply::Sent>
    where
        P: sark::Page<'d, A>,
    {
        use sark::Around as _;
        let sark::Host { app, ink, .. } = &mut *self.host;
        let seat = if P::WAITS {
            use sark::Seat;
            let (_, work) = self.own.lend().keep();
            Some(Seat {
                work,
                seen: self.seen,
            })
        } else {
            None
        };
        let mut pen = after.pen(ink, self.seen);
        pen.terms = P::SHAPE.terms(req.head);
        pen.carrier.echo = echo;
        A::Around::call(
            page,
            app,
            seat,
            req,
            asks,
            reply::Out::new(pen, space.lend()),
        )
    }

    #[inline(never)]
    fn deny<P>(
        &mut self,
        space: &mut queue::Space<'_>,
        req: &request::Request<'_>,
        refusal: sark::Refusal,
        after: &crate::After,
    ) -> Went
    where
        P: sark::Page<'d, A>,
    {
        use sark::Around as _;
        let sark::Host { app, ink, .. } = &mut *self.host;
        let pen = after.pen(ink, self.seen);
        let sent = A::Around::refuse::<P, _>(app, req, refusal, reply::Out::new(pen, space.lend()));
        self.leave(sent, after)
    }

    pub(crate) fn refuse(
        &mut self,
        space: &mut queue::Space<'_>,
        refusal: impl sark::Response,
        after: crate::After,
    ) -> Went {
        let pen = after.pen(&mut self.host.ink, self.seen);
        let sent = refusal.send(reply::Out::new(pen, space.lend()));
        self.leave(sent, &after)
    }
}
