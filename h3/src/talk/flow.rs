use crate::talk;
use dope_manifold::io;
use dope_quic::app;
use sark::{Response as _, reply};
use std::{ops, rc};

enum Form {
    Shut(rc::Rc<sark::Link>),
    Pieces,
    File(u64),
}

/// the turn ends, or the stream goes on with something else
type Next<H> = ops::ControlFlow<io::Pause, Option<talk::State<H>>>;

/// a page that reads its request and writes its answer in pieces
pub(crate) struct Flow {
    form: Form,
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
            form: Form::Shut(link),
            body,
            read: 0,
            room: sark::Room::Free,
            offer,
        })
    }

    pub(crate) fn file(size: u64) -> Box<Self> {
        Box::new(Self {
            form: Form::File(size),
            body: talk::Body::new(None, 0),
            read: 0,
            room: sark::Room::Free,
            offer: reply::Offer::default(),
        })
    }

    fn pen<'a>(&self, ink: &'a mut reply::Ink) -> reply::Pen<'a, crate::Plan<'a>> {
        let mut pen = crate::Plan::pen(self.offer, ink);
        pen.carrier.is_open = !matches!(self.form, Form::Shut(_));
        pen
    }

    pub(crate) fn turn<'w, 'd, A, O>(
        &mut self,
        host: &mut sark::Host<A::Host>,
        work: &mut A::Work,
        wire: &mut io::Io<'w, 'd, O>,
        (pile, hold): (&sark::Pile, &mut app::Hold),
    ) -> crate::Result<Next<A::Held>>
    where
        A: sark::App<'d>,
        O: io::Out<'w, reply::Load>,
    {
        let ended = wire.seen.ended;
        loop {
            use dope_manifold::io::Step;
            let joined = match self.form {
                Form::File(_) => Ok(true),
                _ => self.body.join(&mut wire.input, ended),
            };
            let is_last = match joined {
                Err(fault) if self.body.text.is_empty() => {
                    return self.refuse(host, &mut wire.out, fault);
                }
                joined => joined.unwrap_or(false),
            };
            let pen = self.pen(&mut host.ink);
            let step = match self.form {
                Form::Pieces => self.poll::<A, O, 3>(&mut host.app, work, wire, is_last, pen),
                _ => self.poll::<A, O, 0>(&mut host.app, work, wire, is_last, pen),
            }?;
            let io::Pause { step, due } = match step {
                ops::ControlFlow::Break(pause) => pause,
                ops::ControlFlow::Continue(_) if matches!(self.form, Form::File(1..)) => {
                    return Err(crate::Code::Internal);
                }
                ops::ControlFlow::Continue(sent) => {
                    return talk::State::follow(sent).map(ops::ControlFlow::Continue);
                }
            };
            if let Form::Shut(link) = &self.form
                && let Some(opening) = link.take()
            {
                use sark::reply::Opened;
                let pen = self.pen(&mut host.ink);
                match opening.send(reply::Out::new(pen, &mut wire.out)) {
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
                self.form = Form::Pieces;
                continue;
            }
            if step == Step::Read {
                if let Err(fault) = joined {
                    return self.refuse(host, &mut wire.out, fault);
                }
                self.body.text.close(&mut wire.input);
            }
            hold.window = self.window(pile, ended);
            let step = match step {
                // the page is at rest, a frame of its body is not
                Step::Rest if !wire.input.is_empty() => Step::Read,
                step => step,
            };
            return Ok(ops::ControlFlow::Break(step.by(due)));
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

    fn refuse<'w, H, K>(
        &self,
        host: &mut sark::Host<H>,
        out: &mut impl io::Out<'w, reply::Load>,
        fault: talk::Fault,
    ) -> crate::Result<Next<K>> {
        let refusal = fault.refusal()?;
        if !matches!(self.form, Form::Shut(_)) {
            return Err(crate::Code::Internal);
        }
        let pen = self.pen(&mut host.ink);
        let sent = refusal.send(reply::Out::new(pen, out));
        Ok(ops::ControlFlow::Continue(talk::State::follow(sent)?))
    }

    fn poll<'w, 'd, A, O, const HEAD: usize>(
        &mut self,
        app: &mut A::Host,
        work: &mut A::Work,
        wire: &mut io::Io<'w, 'd, O>,
        is_last: bool,
        pen: reply::Pen<'_, crate::Plan<'_>>,
    ) -> crate::Result<ops::ControlFlow<io::Pause, reply::Sent>>
    where
        A: sark::App<'d>,
        O: io::Out<'w, reply::Load>,
    {
        use dope_manifold::io::{Frame, Seen};
        let most = match self.form {
            Form::File(left) => left.min(usize::MAX as u64) as usize,
            _ => usize::MAX,
        };
        let from = wire.input.at();
        let text = wire.input.front(self.body.text.len());
        let mut inner = io::Io {
            seen: Seen {
                ended: is_last,
                ..wire.seen
            },
            units: &mut *wire.units,
            input: text.ok_or(crate::Code::Internal)?,
            out: Frame::<O, HEAD, 0>::new(&mut wire.out, most),
        };
        let step = A::flow(app, work, &mut inner, pen);
        let read = (inner.input.at() - from) as usize;
        if let Some((head, bytes, [])) = inner.out.seal() {
            if let Form::File(left) = &mut self.form {
                *left -= bytes.len() as u64;
            }
            if let [kind, size @ ..] = &mut head[..] {
                use dope_quic::codec::Varint;
                let wide = Varint::from(bytes.len() as u32).wide::<2>();
                *kind = 0;
                size.copy_from_slice(&wide.ok_or(crate::Code::Internal)?);
            }
        }
        self.body.leave(&mut wire.input, read);
        self.read += read as u64;
        Ok(step)
    }
}
