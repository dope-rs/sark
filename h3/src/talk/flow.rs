use crate::talk;
use dope_manifold::io;
use dope_quic::app;
use sark::{Response as _, reply};
use std::{ops, rc};

enum Wire {
    Shut(rc::Rc<sark::Link>),
    Pieces,
    File(u64),
}

/// the turn ends, or the stream goes on with something else
type Next<B, H> = ops::ControlFlow<io::Said<B>, Option<talk::State<H>>>;

/// a page that reads its request and writes its answer in pieces
pub(crate) struct Flow {
    wire: Wire,
    body: talk::Body,
    /// so much of the body has been read
    read: u64,
    room: sark::Room,
    offer: reply::Offer,
}

impl Flow {
    pub(crate) fn new(
        link: rc::Rc<sark::Link>,
        body: talk::Body,
        offer: reply::Offer,
    ) -> Box<Self> {
        Box::new(Self {
            wire: Wire::Shut(link),
            body,
            read: 0,
            room: sark::Room::Free,
            offer,
        })
    }

    pub(crate) fn file(size: u64) -> Box<Self> {
        Box::new(Self {
            wire: Wire::File(size),
            body: talk::Body::new(None, 0),
            read: 0,
            room: sark::Room::Free,
            offer: reply::Offer::default(),
        })
    }

    fn pen<'a>(&self, ink: &'a mut reply::Ink) -> reply::Pen<'a, crate::Plan<'a>> {
        let mut pen = crate::Plan::pen(self.offer, ink);
        pen.carrier.is_open = !matches!(self.wire, Wire::Shut(_));
        pen
    }

    pub(crate) fn turn<'d, A, I>(
        &mut self,
        host: &mut sark::Host<A::Host>,
        work: &mut A::Work,
        io: &mut I,
        (pile, hold): (&sark::Pile, &mut app::Hold),
    ) -> crate::Result<Next<I::Brand, A::Held>>
    where
        A: sark::App<'d>,
        I: dope_manifold::io::Io<'d, Peer = (), Load = reply::Load>,
    {
        let ended = io.is_ended();
        loop {
            use dope_manifold::io::Step;
            let joined = match self.wire {
                Wire::File(_) => Ok(true),
                _ => self.body.join(&mut io.input(), ended),
            };
            let is_last = match joined {
                Err(fault) if self.body.text.is_empty() => return self.refuse(host, io, fault),
                joined => joined.unwrap_or(false),
            };
            let pen = self.pen(&mut host.ink);
            let step = match self.wire {
                Wire::Pieces => self.poll::<A, I, 3>(&mut host.app, work, io, is_last, pen),
                _ => self.poll::<A, I, 0>(&mut host.app, work, io, is_last, pen),
            }?;
            let sark::Pause { step, due } = match step {
                ops::ControlFlow::Break(pause) => pause,
                ops::ControlFlow::Continue(_) if matches!(self.wire, Wire::File(1..)) => {
                    return Err(crate::Code::Internal);
                }
                ops::ControlFlow::Continue(sent) => {
                    return talk::State::follow(sent).map(ops::ControlFlow::Continue);
                }
            };
            if let Wire::Shut(link) = &self.wire
                && let Some(opening) = link.take()
            {
                use sark::reply::Opened;
                let pen = self.pen(&mut host.ink);
                match opening.send(reply::Out::new(pen, io.parts(()).1)) {
                    Opened::Flows(sent) => {
                        let next = talk::State::follow(sent)?;
                        if next.is_some() {
                            return Ok(ops::ControlFlow::Continue(next));
                        }
                    }
                    Opened::Ends(sent) => {
                        return talk::State::follow(sent).map(ops::ControlFlow::Continue);
                    }
                }
                self.wire = Wire::Pieces;
                continue;
            }
            if step == Step::Read {
                if let Err(fault) = joined {
                    return self.refuse(host, io, fault);
                }
                self.body.text.close(&mut io.input());
            }
            hold.window = self.window(pile, ended);
            let answer = dope_manifold::io::Io::say(&mut *io, step).by(due);
            return Ok(ops::ControlFlow::Break(answer.open()));
        }
    }

    /// how far ahead its peer may send: it asks for more once, when half of a first window has come, until all is read
    fn window(&mut self, pile: &sark::Pile, ended: bool) -> u32 {
        let here = self.body.text.len() as u64;
        let left = if ended { here } else { self.body.left() };
        match self.room {
            sark::Room::Free if self.read + here >= sark::Pile::FREE / 2 => {
                self.room = sark::Room::ahead(left, pile);
            }
            sark::Room::Has(_) if left == 0 => self.room = sark::Room::Free,
            _ => {}
        }
        self.body.window(&self.room)
    }

    fn refuse<'d, H, K, I: dope_manifold::io::Io<'d, Peer = ()>>(
        &self,
        host: &mut sark::Host<H>,
        io: &mut I,
        fault: talk::Fault,
    ) -> crate::Result<Next<I::Brand, K>> {
        let refusal = fault.refusal()?;
        if !matches!(self.wire, Wire::Shut(_)) {
            return Err(crate::Code::Internal);
        }
        let pen = self.pen(&mut host.ink);
        let sent = refusal.send(reply::Out::new(pen, io.parts(()).1));
        Ok(ops::ControlFlow::Continue(talk::State::follow(sent)?))
    }

    fn poll<'d, A, I, const HEAD: usize>(
        &mut self,
        app: &mut A::Host,
        work: &mut A::Work,
        io: &mut I,
        is_last: bool,
        pen: reply::Pen<'_, crate::Plan<'_>>,
    ) -> crate::Result<ops::ControlFlow<sark::Pause, reply::Sent>>
    where
        A: sark::App<'d>,
        I: dope_manifold::io::Io<'d, Peer = (), Load = reply::Load>,
    {
        use dope_manifold::io::{Frame, Io as _};
        let most = match self.wire {
            Wire::File(left) => left.min(usize::MAX as u64) as usize,
            _ => usize::MAX,
        };
        let mut frame = Frame::<HEAD, 0>::new(self.body.text.len(), most, is_last);
        let mut inner = frame.io(io, ()).ok_or(crate::Code::Internal)?;
        let step = A::flow(app, work, &mut inner, pen);
        let read = inner.taken() as usize;
        if let Some((head, bytes, [])) = frame.seal(io, ()) {
            if let Wire::File(left) = &mut self.wire {
                *left -= bytes.len() as u64;
            }
            if let [kind, size @ ..] = &mut head[..] {
                use dope_quic::codec::Varint;
                let wide = Varint::from(bytes.len() as u32).wide::<2>();
                *kind = 0;
                size.copy_from_slice(&wide.ok_or(crate::Code::Internal)?);
            }
        }
        self.body.leave(&mut io.input(), read);
        self.read += read as u64;
        Ok(step)
    }
}
