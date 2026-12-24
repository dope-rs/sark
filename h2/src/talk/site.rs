use crate::{frame, shared, talk};
use dope::queue;
use dope_manifold::{io, keep};
use sark::{head, pack::rows, reply, request};
use std::{marker, net, num, rc};

/// the room of an answer, opened when that is written: until then its page carries one word and not three
struct Lazy<'r, 's>(&'r mut queue::Space<'s>);

impl<'r> reply::Room<'r> for Lazy<'r, '_> {
    #[inline(always)]
    fn open(self, _: usize) -> reply::Sheet<'r> {
        self.0.lend().into()
    }
}

/// where a page is called and its answer goes out
pub(crate) struct Site<'t, 's, 'd, A: sark::App<'d>, T> {
    pub(crate) shared: &'t mut crate::Shared,
    pub(crate) peer: &'t Option<net::SocketAddr>,
    pub(crate) work: &'t mut shared::Streams<'d, A>,
    pub(crate) host: &'t mut sark::Host<A::Host>,
    pub(crate) space: queue::Space<'s>,
    /// the frames that nobody has read
    pub(crate) input: io::Input<'t>,
    pub(crate) seen: &'t io::Seen<'t, 'd>,
    /// the place of the stream whose page is called, until it has a row
    pub(crate) seat: Option<keep::Seat>,
    pub(crate) pace: marker::PhantomData<fn(T)>,
}

impl<'t, 's, 'd, A, T> Site<'t, 's, 'd, A, T>
where
    A: sark::App<'d>,
    T: io::Pace,
    A::Host: keep::Lent<shared::Slot<'d, A>>,
{
    /// a head that says something wrong, `size` as long as nobody has judged it
    #[cold]
    pub(super) fn wrong(
        &mut self,
        stream: num::NonZeroU32,
        is_last: bool,
        (fault, size): (rows::Fault, usize),
    ) -> crate::Went {
        use crate::hpack::MOST;
        use sark::reply::Offer;
        let refusal = match fault {
            rows::Fault::Broken => return crate::Went::End(crate::Code::Compression),
            _ if size > MOST => return crate::Went::End(crate::Code::Calm),
            rows::Fault::Bad => return crate::Went::Cut(crate::Code::Protocol),
            rows::Fault::Long => sark::Refusal::Head,
            rows::Fault::Unknown => sark::Refusal::Unknown,
        };
        let asker = talk::Asker {
            stream,
            cap: None,
            is_last,
            offer: Offer::default(),
        };
        self.send(refusal, asker)
    }

    /// a part of a body that a page reads as it comes, asked for it when no frame is left
    pub(crate) fn body(&mut self, at: u8, data: frame::Data<'t>) -> crate::Went {
        let Some(mut row) = self.work.at(at.into()) else {
            return crate::Went::Cut(crate::Code::Internal);
        };
        let own = &mut row.own.own;
        if let Err(code) = own.come.take(data, self.seen) {
            return crate::Went::Cut(code);
        }
        row.live.call();
        self.shared.is_fed = true;
        let crate::State::Flows(flow) = &mut own.state else {
            return crate::Went::Done;
        };
        let refusal = match flow.push((self.seen, &self.input), data.body) {
            Ok(Ok(())) => {
                own.rest();
                return crate::Went::Done;
            }
            Err(code) => return crate::Went::Cut(code),
            Ok(Err(refusal)) => refusal,
        };
        use crate::talk::follow;
        use sark::Response as _;
        let pen = own.pen(self.shared, &mut self.host.ink, self.seen);
        let sent = refusal.send(reply::Out::new(pen, Lazy(&mut self.space)));
        match follow(self.shared, own, sent, crate::State::Close) {
            Ok(()) => crate::Went::Done,
            Err(code) => crate::Went::Cut(code),
        }
    }

    /// no row was put into the place
    pub(super) fn rise(&mut self) {
        if let Some(seat) = self.seat.take() {
            self.work.rise(seat);
        }
    }

    /// `head` is that of the request if its body may go on
    #[inline(always)]
    fn finish(
        &mut self,
        sent: reply::Sent,
        asker: talk::Asker,
        head: Option<&head::Head<'_>>,
    ) -> crate::Went {
        let reply::Sent::Near(near) = sent else {
            let left = head.and_then(|head| head.body.length);
            return self.stay(sent, (asker, left));
        };
        self.shared.encoder.sent();
        self.shared.trunk.cap.spend(near);
        if asker.is_last {
            crate::Went::Done
        } else {
            crate::Went::Early(near as u32)
        }
    }

    /// it is not out whole: it goes on in a row, or nothing of it is out and there is no place for its text
    #[inline(never)]
    fn stay(
        &mut self,
        sent: reply::Sent,
        (asker, left): (talk::Asker, Option<u64>),
    ) -> crate::Went {
        if !matches!(sent, reply::Sent::Busy) {
            let vacant = vacant(self.work, self.seat.take(), (self.host, self.seen));
            return self.shared.stay(vacant, sent, (asker, left));
        }
        self.shared.encoder.lost();
        let pen = asker.pen(self.shared, &mut self.host.ink, self.seen);
        let out = reply::Out::new(pen, Lazy(&mut self.space));
        match sark::Response::send(sark::Refusal::Busy, out) {
            sent @ reply::Sent::Near(_) => self.finish(sent, asker, None),
            _ => {
                self.shared.encoder.lost();
                crate::Went::Cut(crate::Code::Internal)
            }
        }
    }

    pub(super) fn send(&mut self, value: impl sark::Response, asker: talk::Asker) -> crate::Went {
        let pen = asker.pen(self.shared, &mut self.host.ink, self.seen);
        let sent = value.send(reply::Out::new(pen, Lazy(&mut self.space)));
        self.finish(sent, asker, None)
    }

    #[cold]
    #[inline(never)]
    pub(super) fn refuse<P: sark::Page<'d, A>>(
        &mut self,
        req: &request::Request<'_>,
        refusal: sark::Refusal,
        asker: talk::Asker,
    ) -> crate::Went {
        use sark::Around as _;
        let pen = asker.pen(self.shared, &mut self.host.ink, self.seen);
        let out = reply::Out::new(pen, Lazy(&mut self.space));
        let sent = A::Around::refuse::<P, _>(&mut self.host.app, req, refusal, out);
        self.finish(sent, asker, None)
    }

    /// a page is called with all that it asked for, and gets a row if it stays
    #[inline(always)]
    pub(super) fn call<'a, P: sark::Page<'d, A>>(
        &mut self,
        page: P,
        (req, terms): (&request::Request<'a>, Option<head::Terms<'_>>),
        asks: <P::Asks<'a> as head::Fields<'a>>::Slots,
        asker: talk::Asker,
    ) -> crate::Went {
        use sark::{Around as _, Seat};
        use std::ops::ControlFlow;
        let mut stream = None;
        if P::WAITS {
            stream = vacant(self.work, self.seat.take(), (self.host, self.seen));
            if stream.is_none() {
                return crate::Went::Cut(crate::Code::Refused);
            }
        }
        let seen = stream.as_ref().map(|stream| stream.seen(self.seen));
        let seat = stream
            .as_mut()
            .zip(seen.as_ref())
            .map(|(stream, seen)| Seat {
                work: stream.work(),
                seen,
            });
        let mut pen = asker.pen(self.shared, &mut self.host.ink, self.seen);
        pen.terms = terms;
        let out = reply::Out::new(pen, Lazy(&mut self.space));
        let app = &mut self.host.app;
        match A::Around::call(page, app, seat, req, asks, out) {
            ControlFlow::Continue(sent) => {
                if let Some(stream) = stream {
                    if !matches!(sent, reply::Sent::Near(_) | reply::Sent::Busy) {
                        let left = req.head.body.length;
                        return self.shared.stay(Some(stream), sent, (asker, left));
                    }
                    stream.over(self.host).leave(self.host);
                }
                self.finish(sent, asker, Some(req.head))
            }
            ControlFlow::Break(wait) => {
                use crate::talk::{Flow, Stream};
                let state = match req.link {
                    Some(link) => crate::State::Flows(Flow::new(rc::Rc::clone(link))),
                    None => crate::State::Runs(wait.kept),
                };
                let Some(stream) = stream else {
                    return crate::Went::Cut(crate::Code::Internal);
                };
                let shared = &mut *self.shared;
                let left = req.head.body.length;
                let own = Stream::new(asker, (left, shared.settings.window), state);
                let mut row = shared.enter(stream, own);
                if req.link.is_some() {
                    row.live.call();
                    shared.is_fed = true;
                    return crate::Went::Done;
                }
                row.own.own.is_due = !wait.due.is_none();
                use dope_manifold::io::Step;
                row.live.wait::<T>(Step::Wait, wait.due, self.seen.now);
                crate::Went::Done
            }
        }
    }

    /// a page whose head is kept if `all` of it is asked for, or that reads its body as it comes
    pub(super) fn keep<'a, P: sark::Page<'d, A>>(
        &mut self,
        page: P,
        (sound, mut req, part): (rows::Sound<'a>, request::Request<'a>, &'a [u8]),
        asker: talk::Asker,
        all: bool,
    ) -> crate::Went {
        use sark::{Link, reply::Wire, request::Body};
        let (shape, whole) = (P::SHAPE, req.head);
        if shape.flows
            && !asker.is_last
            && whole.body.expect
            && let Err(code) = self.urge(asker.stream)
        {
            return crate::Went::Cut(code);
        }
        let spare = &mut self.host.spare;
        let kept = all.then(|| sound.whole(spare, whole, part, self.seen));
        let kept = match kept.transpose() {
            Ok(kept) => kept,
            Err(error) => return self.send(error, asker),
        };
        let link = shape
            .flows
            .then(|| rc::Rc::new(Link::new(Wire::Two, shape.most)));
        let stored = kept.as_ref().map(|kept| head::Head {
            target: whole.target,
            ..kept.head()
        });
        req.head = stored.as_ref().unwrap_or(whole);
        req.body = kept.as_ref().map_or(Body::new(part), Into::into);
        req.link = link.as_ref();
        let asks = sound.read::<P::Asks<'_>>(whole.target.query);
        let terms = shape.terms(req.head);
        let went = self.call(page, (&req, terms), asks, asker);
        if let Some(kept) = kept {
            self.host.spare.give(kept);
        }
        went
    }

    /// the word 100: its peer sends the body only now
    #[cold]
    pub(super) fn urge(&mut self, stream: num::NonZeroU32) -> Result<(), crate::Code> {
        use crate::Frame;
        use o3::data::bytes::write::Fixed;
        let encoder = &mut self.shared.encoder;
        let told = encoder.update().map_or(&b""[..], Fixed::as_bytes);
        let head = Frame::lines(stream.get(), 5 + told.len(), false);
        self.space
            .put(&head)
            .and_then(|()| self.space.put(told))
            .and_then(|()| self.space.put(b"\x08\x03100"))
            .map_err(|_full| crate::Code::Internal)?;
        encoder.sent();
        Ok(())
    }
}

/// a stream whose page is called, in the place that it has or in a new one
fn vacant<'t, 'd, A>(
    work: &'t mut shared::Streams<'d, A>,
    seat: Option<keep::Seat>,
    (host, seen): (&mut sark::Host<A::Host>, &io::Seen<'_, 'd>),
) -> Option<shared::Vacant<'t, 'd, A>>
where
    A: sark::App<'d>,
    A::Host: keep::Lent<shared::Slot<'d, A>>,
{
    use dope_manifold::keep::Vacant;
    let place = match seat {
        Some(seat) => Some(work.sit(seat, host)),
        None => work.vacant(host, seen),
    };
    place.map(Vacant::begin)
}
