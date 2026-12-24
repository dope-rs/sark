use crate::talk;
use dope::{timer, wake};
use dope_manifold::{io, keep};
use sark::{head, pack::rows, reply, request};
use std::{net, ops, rc};

/// how a turn goes on when a request has been looked at
pub(crate) enum Went {
    Over,
    /// the head is not all there
    More,
    /// what stays lies in its place and goes on at once
    Stays,
    /// and this one waits
    Waits(timer::Due),
}

/// what came behind a head
pub(crate) struct Behind<'t, 'w> {
    pub input: &'t mut io::Input<'w>,
    pub ended: bool,
}

/// what a request finds
pub(crate) struct Site<'t, 'w, 'd, A: sark::App<'d>> {
    pub app: &'t mut A::Host,
    pub ink: &'t mut reply::Ink,
    pub spare: &'t mut sark::Spare<head::Kept>,
    pub peer: &'t Option<net::SocketAddr>,
    pub work: keep::Work<'t, talk::Work<A::Held, A::Work>>,
    pub behind: Behind<'t, 'w>,
    pub now: timer::Tick,
    pub wake: wake::Wake<'d>,
}

/// what a request has beside its first lines
pub(super) struct More<'b> {
    pub kept: Option<rc::Rc<head::Kept>>,
    pub data: &'b [u8],
}

impl Behind<'_, '_> {
    pub(super) fn is_bare(&self) -> bool {
        self.ended && self.input.is_empty()
    }

    /// a body that nobody reads, judged if it is all there
    pub(super) fn discard(&mut self, left: Option<u64>) -> Result<(), talk::Fault> {
        if !self.ended || self.input.is_empty() {
            return Ok(());
        }
        let mut body = talk::Body::new(left, usize::MAX);
        body.join(self.input, true).map(drop)
    }
}

impl<'w, 'd, A: sark::App<'d>> Site<'_, 'w, 'd, A> {
    fn after(&mut self, sent: reply::Sent) -> crate::Result<Went> {
        match sent {
            reply::Sent::Near(_) => Ok(Went::Over),
            sent => Ok(self.stay(talk::State::follow(sent)?)),
        }
    }

    /// what stays goes into its place
    fn stay(&mut self, stay: Option<talk::State<A::Held>>) -> Went {
        let Some(stay) = stay else {
            return Went::Over;
        };
        self.work.lend().keep().0.0 = Some(crate::Talk::new(stay, timer::Due::NONE));
        Went::Stays
    }

    pub(crate) fn tell<'r>(
        &mut self,
        room: impl io::Room<'r>,
        answer: impl sark::Response,
        offer: reply::Offer,
    ) -> crate::Result<Went> {
        let pen = crate::Plan::bare(offer, &mut *self.ink);
        let sent = answer.send(reply::Out::new(pen, room));
        self.after(sent)
    }

    pub(crate) fn fault<'r>(
        &mut self,
        room: impl io::Room<'r>,
        fault: talk::Fault,
        offer: reply::Offer,
    ) -> crate::Result<Went> {
        let refusal = fault.refusal()?;
        self.tell(room, refusal, offer)
    }

    pub(super) fn refuse<'r, P: sark::Page<'d, A>>(
        &mut self,
        room: impl io::Room<'r>,
        req: &request::Request<'_>,
        refusal: sark::Refusal,
        offer: reply::Offer,
    ) -> crate::Result<Went> {
        use sark::Around as _;
        let pen = crate::Plan::bare(offer, &mut *self.ink);
        let out = reply::Out::new(pen, room);
        let sent = A::Around::refuse::<P, _>(self.app, req, refusal, out);
        self.after(sent)
    }

    /// refused by its head, which is made again for it: the head of a page never lies in memory
    #[cold]
    pub(super) fn deny<'r, P: sark::Page<'d, A>>(
        &mut self,
        room: impl io::Room<'r>,
        (sound, query): (rows::Sound<'_>, &mut rows::Pad),
        refusal: sark::Refusal,
        offer: reply::Offer,
    ) -> crate::Result<Went> {
        use sark::request::Body;
        let head = match sound.letters(query) {
            Ok(head) => head,
            Err(fault) => return self.fault(room, fault.into(), offer),
        };
        let req = request::Request::new(&head, Body::NONE, self.peer);
        self.refuse::<P>(room, &req, refusal, offer)
    }

    /// the page answers now, or says until when it waits
    fn call<'a, 'r, P: sark::Page<'d, A>>(
        &mut self,
        room: impl io::Room<'r>,
        page: P,
        req: &request::Request<'a>,
        asks: <P::Asks<'a> as sark::head::Fields<'a>>::Slots,
        offer: reply::Offer,
    ) -> ops::ControlFlow<sark::Wait, crate::Result<Went>> {
        use sark::Around as _;
        let mut pen = crate::Plan::pen(offer, &mut *self.ink);
        pen.terms = P::SHAPE.terms(req.head);
        let mut seat = None;
        if P::WAITS {
            use sark::Seat;
            seat = Some(Seat {
                work: &mut self.work.lend().keep().1,
                now: self.now,
                wake: self.wake,
            });
        }
        let out = reply::Out::new(pen, room);
        let sent = A::Around::call(page, self.app, seat, req, asks, out)?;
        ops::ControlFlow::Continue(self.after(sent))
    }

    /// the page reads the body itself
    pub(super) fn flow<'a, 'r, P: sark::Page<'d, A>>(
        &mut self,
        room: impl io::Room<'r>,
        page: P,
        (mut req, link): (request::Request<'a>, &'a mut Option<rc::Rc<sark::Link>>),
        asks: <P::Asks<'a> as sark::head::Fields<'a>>::Slots,
        offer: reply::Offer,
    ) -> crate::Result<Went> {
        let mut room = room.space();
        if self.is_urged(req.head) {
            urge(&mut room)?;
        }
        let link = link.insert(rc::Rc::new(sark::Link::new(
            reply::Wire::Three,
            P::SHAPE.most,
        )));
        req.link = Some(link);
        match self.call(room, page, &req, asks, offer) {
            ops::ControlFlow::Continue(told) => told,
            ops::ControlFlow::Break(_) => {
                use crate::talk::Flow;
                let body = talk::Body::new(req.head.body.length, P::SHAPE.most);
                let flow = Flow::new(rc::Rc::clone(link), body, offer);
                Ok(self.stay(Some(talk::State::Flows(flow))))
            }
        }
    }

    pub(super) fn run<'a, 'r, P: sark::Page<'d, A>>(
        &mut self,
        room: impl io::Room<'r>,
        page: P,
        req: &request::Request<'a>,
        asks: <P::Asks<'a> as sark::head::Fields<'a>>::Slots,
        offer: reply::Offer,
    ) -> crate::Result<Went> {
        match self.call(room, page, req, asks, offer) {
            ops::ControlFlow::Continue(told) => told,
            ops::ControlFlow::Break(sark::Wait { due, kept }) => {
                use crate::talk::Run;
                let stay = talk::State::Runs(Run { offer, kept });
                self.work.lend().keep().0.0 = Some(crate::Talk::new(stay, due));
                Ok(Went::Waits(due))
            }
        }
    }

    /// does the peer wait for a word of ours before it sends its body
    fn is_urged(&self, head: &head::Head<'_>) -> bool {
        head.body.expect && !self.behind.ended && self.behind.input.is_empty()
    }

    /// what the page asks beside its first lines, or how the request ends without it
    pub(super) fn more<'a, 'r, P: sark::Page<'d, A>, R: io::Room<'r>>(
        &mut self,
        room: R,
        page: P,
        (sound, bare): (rows::Sound<'a>, &request::Request<'_>),
        asks: &mut Option<<P::Asks<'a> as sark::head::Fields<'a>>::Slots>,
        offer: reply::Offer,
    ) -> Result<(R, More<'w>), crate::Result<Went>> {
        let shape = P::SHAPE;
        let head = bare.head;
        let late = P::late(head);
        let is_whole = P::KEEPS || shape.terms(head).is_some();
        let mut data = b"".as_slice();
        if const { P::SHAPE.is_whole() } {
            let is_urged = self.is_urged(head);
            let mut body = talk::Body::new(head.body.length, usize::MAX);
            let Behind { input, ended } = &mut self.behind;
            let is_last = match body.join(input, *ended) {
                Ok(is_last) => is_last,
                Err(fault) => return Err(self.fault(room, fault, offer)),
            };
            if !is_last {
                use crate::talk::Gather;
                use sark::Room;
                if is_urged {
                    urge(&mut room.space()).map_err(Err)?;
                }
                let most = shape.most as u64;
                let need = head.body.length.map_or(most, |size| size.min(most));
                let (now, spare) = (self.now, &mut *self.spare);
                let held = asks
                    .take()
                    .and_then(<P::Asks<'a> as sark::head::Fields<'a>>::hold)
                    .and_then(|held| page.hold(held));
                let kept = match held {
                    Some(_) => spare.body(shape.most),
                    None => sound.keep::<P::Asks<'_>>(spare, head, shape.most, is_whole),
                };
                let gather = Box::new(Gather {
                    held,
                    kept,
                    since: now,
                    body,
                    room: Room::new(need),
                    offer,
                    refusal: late.err(),
                });
                return Err(Ok(self.stay(Some(talk::State::Comes(gather)))));
            }
            let size = body.text.len();
            if size > shape.most {
                return Err(self.refuse::<P>(room, bare, sark::Refusal::Large, offer));
            }
            data = self
                .behind
                .input
                .take(size)
                .ok_or(Err(crate::Code::Internal))?;
        } else if !shape.flows
            && let Err(fault) = self.behind.discard(head.body.length)
        {
            return Err(self.fault(room, fault, offer));
        }
        if let Err(refusal) = late {
            return Err(self.refuse::<P>(room, bare, refusal, offer));
        }
        let kept = is_whole
            .then(|| sound.whole(self.spare, head, data))
            .transpose();
        let kept = match kept {
            Ok(kept) => kept,
            Err(refusal) => return Err(self.tell(room, refusal, offer)),
        };
        Ok((room, More { kept, data }))
    }
}

/// 100, before the body is waited for
fn urge<B>(space: &mut io::Space<'_, B>) -> crate::Result<()> {
    use o3::data::bytes::write::Fixed;
    static HEAD: Fixed<16> = {
        let line: Fixed<16> = reply::Wire::Three.line(":status", b"100");
        Fixed::new(&[1, 2 + line.len() as u8, 0, 0]).join(&line)
    };
    let put = space.put(HEAD.as_bytes());
    put.map_err(|_stall| crate::Code::Internal)
}
