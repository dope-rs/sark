use crate::talk;
use dope::{timer, wake};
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

/// the wire of a page whose body has been put aside
struct Feed<'a, I> {
    wire: &'a mut I,
    bytes: &'a mut [u8],
    start: &'a mut u32,
    is_last: bool,
}

impl<'d, I: io::Io<'d, Peer = ()>> io::Io<'d> for Feed<'_, I> {
    type Peer = ();
    type Brand = I::Brand;
    type Load = I::Load;
    type Room<'r>
        = io::Space<'r, Self::Brand>
    where
        Self: 'r;

    fn now(&self) -> timer::Tick {
        self.wire.now()
    }

    fn landed(&self) -> timer::Tick {
        self.wire.landed()
    }

    fn wake(&self) -> wake::Wake<'d> {
        self.wire.wake()
    }

    fn is_ended(&self) -> bool {
        self.is_last
    }

    fn taken(&self) -> u32 {
        *self.start
    }

    fn spend(&mut self) -> Result<(), io::Stall<I::Brand>> {
        self.wire.spend()
    }

    fn parts(&mut self, (): ()) -> (io::Input<'_>, io::Space<'_, I::Brand>) {
        let space = self.wire.space();
        let bytes = &mut self.bytes[*self.start as usize..];
        (io::Input::new(bytes, self.start), space)
    }

    fn fin(&mut self) {}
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

    pub(crate) fn poll<'d, A, I>(
        &mut self,
        app: &mut A::Host,
        work: &mut A::Work,
        io: &mut I,
        pen: reply::Pen<'_, crate::Plan<'_>>,
        is_last: bool,
    ) -> Result<(Step, usize), crate::Code>
    where
        A: sark::App<'d>,
        I: io::Io<'d, Peer = (), Load = reply::Load>,
    {
        const HEAD: usize = crate::Frame::HEAD;
        let (stream, most) = (pen.carrier.stream, pen.carrier.most);
        let held = self.held();
        let mut feed = Feed {
            wire: io,
            bytes: &mut self.bytes,
            start: &mut self.start,
            is_last,
        };
        let mut wrote = 0;
        let step = match &mut self.wire {
            Wire::Shut(_) => A::flow(app, work, &mut feed, pen),
            Wire::Open(_, left) => {
                let most = left.map_or(most, |n| n.min(most as u64) as usize);
                let mut frame = dope_manifold::io::Frame::<HEAD, 0>::new(held, most, is_last);
                let mut inner = frame.io(&mut feed, ()).ok_or(crate::Code::Internal)?;
                let step = A::flow(app, work, &mut inner, pen);
                if let Some((head, body, [])) = frame.seal(&mut feed, ()) {
                    wrote = body.len();
                    *head = crate::Frame::data(stream.get(), wrote, false);
                    if let Some(left) = left {
                        *left -= wrote as u64;
                    }
                }
                frame.close(&mut feed, ());
                step
            }
        };
        if self.start as usize == self.bytes.len() {
            self.bytes.clear();
            self.start = 0;
        }
        Ok((step, wrote))
    }
}
