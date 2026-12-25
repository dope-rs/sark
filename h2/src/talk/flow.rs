use crate::talk;
use dope_manifold::{conn, io};
use sark::reply;
use std::{ops, rc};

type Step = ops::ControlFlow<sark::Pause, reply::Sent>;

/// how far an answer in pieces has come
pub(crate) enum Wire {
    /// it has not begun; a page that writes it itself says through the link how it does
    Shut(Option<rc::Rc<sark::Link>>),
    /// what of its head has still to go, and how much of its body if the size was said
    Open(Option<talk::Send>, Option<u64>),
}

/// a page that reads its body as it comes or writes its answer in pieces, or a file on its way
pub(crate) struct Flow {
    pub(crate) wire: Wire,
    /// so much more its page takes of the body, if it reads that itself
    pub(crate) room: Option<usize>,
    /// what has come of it and is not read
    pub(crate) bytes: conn::Kept,
}

impl Flow {
    pub(crate) const fn new(link: Option<rc::Rc<sark::Link>>, room: Option<usize>) -> Self {
        Self::on(room, Wire::Shut(link))
    }

    pub(crate) const fn rest(size: u64, head: Option<talk::Send>) -> Self {
        Self::on(None, Wire::Open(head, Some(size)))
    }

    const fn on(room: Option<usize>, wire: Wire) -> Self {
        Self {
            wire,
            room,
            bytes: conn::Kept::new(),
        }
    }

    pub(crate) fn held(&self) -> usize {
        self.bytes.len()
    }

    pub(crate) fn push<'w>(
        &mut self,
        (seen, input): (&io::Seen<'_, '_>, &io::Input<'w>),
        body: &'w [u8],
    ) -> Result<Result<(), sark::Refusal>, crate::Code> {
        let Some(room) = self.room else {
            return Ok(Ok(()));
        };
        let Some(room) = room.checked_sub(body.len()) else {
            return match self.wire {
                Wire::Open(..) => Err(crate::Code::Cancel),
                Wire::Shut(_) => Ok(Err(sark::Refusal::Large)),
            };
        };
        self.room = Some(room);
        self.bytes.push(seen, input, body);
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
        O: io::Out<'w, reply::Owed>,
    {
        const HEAD: usize = crate::Frame::HEAD;
        let (stream, most) = (pen.carrier.stream, pen.carrier.most);
        let seen = io::Seen {
            ended: self.room.is_none() || is_last,
            ..wire.seen
        };
        let units = &mut *wire.units;
        let input = io::Input::new(self.bytes.as_mut(), 0);
        let mut wrote = 0;
        let (step, read);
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
                read = aside.input.at();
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
                read = aside.input.at();
                if let Some((head, body, [])) = aside.out.seal() {
                    wrote = body.len();
                    *head = crate::Frame::data(stream.get(), wrote, false);
                    if let Some(left) = left {
                        *left -= wrote as u64;
                    }
                }
            }
        }
        self.bytes.skip(read as usize);
        (step, wrote)
    }
}
