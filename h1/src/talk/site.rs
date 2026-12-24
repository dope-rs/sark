use crate::talk;
use dope::{timer, wake};
use dope_manifold::{io, keep};
use sark::{head, reply, request};
use std::{marker, net, ops};

/// what one turn lends to a message
pub(crate) struct Site<'t, 'd, A: sark::App<'d>, T> {
    pub(crate) host: &'t mut sark::Host<A::Host>,
    pub(crate) own: keep::Work<'t, talk::Own<'d, A>>,
    pub(crate) peer: &'t Option<net::SocketAddr>,
    pub(crate) now: timer::Tick,
    pub(crate) wake: wake::Wake<'d>,
    pub(crate) due: timer::Due,
    /// nothing more comes, the time is over or the peer has ended
    pub(crate) is_dry: bool,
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

impl<'t, 'd, A: sark::App<'d>, T> Site<'t, 'd, A, T> {
    #[inline(always)]
    pub(crate) fn new(
        (host, own): (
            &'t mut sark::Host<A::Host>,
            keep::Work<'t, talk::Own<'d, A>>,
        ),
        peer: &'t Option<net::SocketAddr>,
        wire: &impl io::Io<'d>,
        is_late: bool,
    ) -> Self {
        Self {
            host,
            own,
            peer,
            now: wire.now(),
            wake: wire.wake(),
            due: timer::Due::NONE,
            is_dry: is_late || wire.is_ended(),
            owed: None,
            pace: marker::PhantomData,
        }
    }
}

impl<'d, A: sark::App<'d>, T: io::Pace> Site<'_, 'd, A, T> {
    pub(crate) fn stay(&mut self, state: crate::State<A::Held>) {
        let (place, _) = self.own.lend().keep();
        *place = Some(state);
    }

    /// calls a page whose request has just come
    #[inline(never)]
    pub(crate) fn page<P, B>(
        &mut self,
        space: &mut io::Space<'_, B>,
        page: P,
        front: &mut crate::Front<'_>,
    ) -> (Went, usize)
    where
        P: sark::Page<'d, A>,
    {
        use crate::Short;
        use sark::{Around as _, head::Fields as _, request::Entries};
        let shape = P::SHAPE;
        let mut link = None;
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
        if let Err(refusal) = A::Around::admit::<P>(&mut self.host.app, &req, has_body, self.now) {
            after.ends(is_asked);
            after.skip();
            return (self.deny::<P, B>(space, &req, refusal, &after), rest.len());
        }
        after.packs = shape.packs;
        if shape.terms || shape.packs {
            after.accept = head.accept;
        }
        if shape.flows {
            use sark::{Link, reply::Wire};
            let mut fresh = Link::new(Wire::One, shape.most);
            fresh.read = T::READ;
            req.link = Some(link.insert(self.host.links.take(fresh)));
            after.ends(is_asked && shape.body.is_none());
        } else if has_body && shape.body.is_none() {
            after.ends(is_asked);
            after.skip();
        } else if has_body {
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
                self.later(head, after, held, shape.most);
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
        let echo = echo.as_ref();
        let went = match self.call::<P, B>(space, page, &req, asks, (&after, echo)) {
            ops::ControlFlow::Continue(sent) => {
                if let Some(link) = link {
                    self.host.links.give(link);
                }
                if let Some(size) = echo.and_then(|echo| echo.size()) {
                    return (self.leave(sent, &after.back(size)), rest.len() + size);
                }
                self.leave(sent, &after)
            }
            ops::ControlFlow::Break(wait) => match link {
                Some(link) if P::SHAPE.pipes && !after.left.has_body() => {
                    self.stay(crate::State::Pipe(after, link));
                    Went::Stays
                }
                Some(link) => {
                    use crate::talk::Flow;
                    let flow = Flow::new(after, link, is_asked && shape.body.is_some());
                    self.stay(crate::State::Flows(flow.into()));
                    Went::Stays
                }
                None => self.wait(wait, after),
            },
        };
        (went, rest.len())
    }

    /// calls a page whose request has waited for its body
    pub(crate) fn again<'a, P, B>(
        &mut self,
        space: &mut io::Space<'_, B>,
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
        match self.call::<P, B>(space, page, req, asks, (&after, None)) {
            ops::ControlFlow::Continue(sent) => self.leave(sent, &after),
            ops::ControlFlow::Break(wait) => self.wait(wait, after),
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
        after: crate::After,
        held: Option<A::Held>,
        most: usize,
    ) {
        use sark::head::Kept;
        use std::rc::Rc;
        let kept = match held {
            Some(_) => self.host.spare.body(most),
            None => Rc::new(Kept::new(front, most)),
        };
        self.stay(crate::State::Comes(after, kept, held, self.now));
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
    pub(crate) fn stop<B>(
        &mut self,
        space: &mut io::Space<'_, B>,
        refusal: sark::Refusal,
    ) -> (Went, usize) {
        (self.refuse(space, refusal, crate::After::LAST), 0)
    }

    #[inline(always)]
    fn call<'a, P, B>(
        &mut self,
        space: &mut io::Space<'_, B>,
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
                now: self.now,
                wake: self.wake,
            })
        } else {
            None
        };
        let mut pen = after.pen(ink);
        pen.terms = P::SHAPE.terms(req.head);
        pen.carrier.echo = echo;
        A::Around::call(page, app, seat, req, asks, reply::Out::new(pen, space))
    }

    #[inline(never)]
    fn deny<P, B>(
        &mut self,
        space: &mut io::Space<'_, B>,
        req: &request::Request<'_>,
        refusal: sark::Refusal,
        after: &crate::After,
    ) -> Went
    where
        P: sark::Page<'d, A>,
    {
        use sark::Around as _;
        let sark::Host { app, ink, .. } = &mut *self.host;
        let pen = after.pen(ink);
        let sent = A::Around::refuse::<P, _>(app, req, refusal, reply::Out::new(pen, space));
        self.leave(sent, after)
    }

    pub(crate) fn refuse<B>(
        &mut self,
        space: &mut io::Space<'_, B>,
        refusal: impl sark::Response,
        after: crate::After,
    ) -> Went {
        let pen = after.pen(&mut self.host.ink);
        let sent = refusal.send(reply::Out::new(pen, space));
        self.leave(sent, &after)
    }
}
