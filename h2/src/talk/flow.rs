use crate::talk;
use dope_manifold::io;
use sark::reply;
use std::{ops, rc};

type Step = ops::ControlFlow<sark::Pause, reply::Sent>;

/// how far an answer in pieces has come
pub(crate) enum Wire {
    /// it has not begun; its page says through the link how it does
    Shut(rc::Rc<sark::Link>),
    /// what of its head has still to go, and how much of its body if the size was said
    Open(Option<talk::Send>, Option<u64>),
}

/// a page that reads its body as it comes and writes its answer in pieces, or a file on its way
pub(crate) struct Flow {
    pub(crate) wire: Wire,
    /// so much more its page takes
    pub(crate) room: usize,
    pub(crate) bytes: Vec<u8>,
    start: u32,
}

impl Flow {
    pub(crate) fn new(link: rc::Rc<sark::Link>) -> Self {
        Self::on(link.most, Wire::Shut(link))
    }

    pub(crate) const fn rest(size: u64, head: Option<talk::Send>) -> Self {
        Self::on(0, Wire::Open(head, Some(size)))
    }

    const fn on(room: usize, wire: Wire) -> Self {
        Self {
            wire,
            room,
            bytes: Vec::new(),
            start: 0,
        }
    }

    pub(crate) fn held(&self) -> usize {
        self.bytes.len() - self.start as usize
    }

    pub(crate) fn push(
        &mut self,
        body: &[u8],
        window: u64,
    ) -> Result<Result<(), sark::Refusal>, crate::Code> {
        let Some(room) = self.room.checked_sub(body.len()) else {
            return match self.wire {
                Wire::Open(..) => Err(crate::Code::Cancel),
                Wire::Shut(_) => Ok(Err(sark::Refusal::Large)),
            };
        };
        self.room = room;
        if self.start != 0 && self.bytes.len() + body.len() > self.bytes.capacity() {
            self.bytes.drain(..self.start as usize);
            self.start = 0;
        }
        let size = self.bytes.len() + body.len();
        if size > self.bytes.capacity() {
            let limit = (2 * size).min(window as usize).max(size);
            self.bytes.reserve_exact(limit - self.bytes.len());
        }
        self.bytes.extend_from_slice(body);
        Ok(Ok(()))
    }

    /// how its page goes on, and how much of its answer is written
    pub(crate) fn poll<'w, 'd, A, O>(
        &mut self,
        (app, work): (&mut A::Host, &mut A::Work),
        wire: &mut io::Io<'w, 'd, O>,
        pen: reply::Pen<'_, crate::Plan<'_>>,
        is_last: bool,
    ) -> (Step, usize)
    where
        A: sark::App<'d>,
        O: io::Out<'w, reply::Load>,
    {
        use dope_manifold::io::{Input, Seen};
        const HEAD: usize = crate::Frame::HEAD;
        let (stream, most) = (pen.carrier.stream, pen.carrier.most);
        let seen = Seen {
            ended: is_last,
            ..wire.seen
        };
        let units = &mut *wire.units;
        let input = Input::new(&mut self.bytes[self.start as usize..], self.start);
        let mut wrote = 0;
        let step;
        match &mut self.wire {
            Wire::Shut(_) => {
                use dope_manifold::io::Aside;
                let mut aside = io::Io {
                    seen,
                    units,
                    input,
                    out: Aside(&mut wire.out),
                };
                step = A::flow(app, work, &mut aside, pen);
                self.start = aside.input.at();
            }
            Wire::Open(_, left) => {
                let most = left.map_or(most, |n| n.min(most as u64) as usize);
                let mut aside = io::Io {
                    seen,
                    units,
                    input,
                    out: io::Frame::<_, HEAD, 0>::new(&mut wire.out, most),
                };
                step = A::flow(app, work, &mut aside, pen);
                self.start = aside.input.at();
                if let Some((head, body, [])) = aside.out.seal() {
                    wrote = body.len();
                    *head = crate::Frame::data(stream.get(), wrote, false);
                    if let Some(left) = left {
                        *left -= wrote as u64;
                    }
                }
            }
        }
        if self.start as usize == self.bytes.len() {
            self.bytes.clear();
            self.start = 0;
        }
        (step, wrote)
    }
}
