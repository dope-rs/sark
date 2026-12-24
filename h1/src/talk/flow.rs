use crate::talk;
use dope_manifold::io;
use sark::reply;
use std::{ops, rc};

/// the room that its opening needs
const OPENING: u32 = 8 << 10;
const END: &[u8] = b"0\r\n\r\n";

/// a page that reads its body and writes its answer in pieces
pub struct Flow {
    after: crate::After,
    /// what stands open of its body, in front of what nobody has read
    came: io::Joined,
    link: rc::Rc<sark::Link>,
    wire: Wire,
    room: u64,
    is_asked: bool,
    pub(crate) is_slow: bool,
}

/// how the body of its answer goes out, once it has begun
#[derive(Clone, Copy, PartialEq, Eq)]
enum Wire {
    Shut,
    Sized(u64),
    Chunks,
    Raw,
}

type Next = Result<Option<talk::Owed>, sark::Refusal>;

impl Flow {
    pub(crate) fn new(after: crate::After, link: rc::Rc<sark::Link>, is_asked: bool) -> Self {
        Self {
            after,
            came: io::Joined::default(),
            room: link.most as u64,
            link,
            wire: Wire::Shut,
            is_asked,
            is_slow: false,
        }
    }

    pub(crate) fn rest(after: crate::After, size: u64) -> Self {
        Self {
            wire: Wire::Sized(size),
            ..Self::new(after, sark::Link::new(reply::Wire::One, 0).into(), false)
        }
    }

    pub(crate) fn is_shut(&self) -> bool {
        self.wire == Wire::Shut
    }

    pub(crate) fn turn<'d, A, I>(
        &mut self,
        host: &mut sark::Host<A::Host>,
        work: &mut A::Work,
        io: &mut I,
    ) -> ops::ControlFlow<sark::Pause, Next>
    where
        A: sark::App<'d>,
        I: io::Io<'d, Peer = (), Load = reply::Load>,
    {
        loop {
            use dope_manifold::io::Step;
            if self.is_shut()
                && let Err(stall) = io.space().fits(OPENING)
            {
                use dope::timer::Due;
                let pause = sark::Pause {
                    step: Step::Again(stall.why()),
                    due: Due::NONE,
                };
                return ops::ControlFlow::Break(pause);
            }
            let fault = self.join(io).err();
            if let Some(refusal) = fault
                && self.came.is_empty()
            {
                return ops::ControlFlow::Continue(self.fail(refusal));
            }
            let step = if self.wire == Wire::Chunks {
                self.run::<A, I, 6, 2>(host, work, io)
            } else {
                self.run::<A, I, 0, 0>(host, work, io)
            };
            let Some(step) = step else {
                return ops::ControlFlow::Continue(Ok(Some(talk::Owed::Close)));
            };
            let pause = match step {
                ops::ControlFlow::Continue(sent) => {
                    self.came.close(&mut io.input());
                    self.after = self.owes();
                    return ops::ControlFlow::Continue(Ok(self.end(sent)));
                }
                ops::ControlFlow::Break(pause) => pause,
            };
            if let Some(opening) = self.link.take() {
                if let Some(owed) = self.open(host, opening, io.space()) {
                    return ops::ControlFlow::Continue(Ok(Some(owed)));
                }
                continue;
            }
            self.is_slow = pause.step == Step::Read;
            if self.is_slow {
                if let Some(refusal) = fault {
                    return ops::ControlFlow::Continue(self.fail(refusal));
                }
                self.came.close(&mut io.input());
                if self.is_asked {
                    self.is_asked = io.space().put(talk::CONTINUE).is_err();
                }
            }
            return ops::ControlFlow::Break(pause);
        }
    }

    fn fail(&self, refusal: sark::Refusal) -> Next {
        if self.is_shut() {
            Err(refusal)
        } else {
            Ok(Some(talk::Owed::Close))
        }
    }

    /// joins all that has come of the body, as far as it is right
    fn join<'d, I: io::Io<'d, Peer = ()>>(&mut self, io: &mut I) -> Result<(), sark::Refusal> {
        let is_gone = io.is_ended();
        let mut input = io.input();
        while self.after.left.has_body() {
            let mut left = self.after.left;
            let (part, size) = left.read(&input.bytes()[self.came.end()..])?;
            let count = part.len();
            if (self.came.len() + count) as u64 > self.room {
                return Err(sark::Refusal::Large);
            }
            if size == 0 {
                break;
            }
            self.came.join(&mut input, size - count..size, size);
            self.after.left = left;
            self.is_asked &= self.came.is_empty() && left.has_body();
        }
        if is_gone && self.came.is_empty() && self.after.left.has_body() {
            return Err(sark::Refusal::Bad);
        }
        Ok(())
    }

    /// what the head asks with all that its page has not read
    fn owes(&self) -> crate::After {
        let mut after = self.after;
        after.left.back(self.came.len() as u64);
        after
    }

    fn run<'d, A, I, const HEAD: usize, const TAIL: usize>(
        &mut self,
        host: &mut sark::Host<A::Host>,
        work: &mut A::Work,
        io: &mut I,
    ) -> Option<ops::ControlFlow<sark::Pause, reply::Sent>>
    where
        A: sark::App<'d>,
        I: io::Io<'d, Peer = (), Load = reply::Load>,
    {
        use dope_manifold::io::{Frame, Io as _};
        let most = match self.wire {
            Wire::Sized(left) => left.min(usize::MAX as u64) as usize,
            _ => usize::MAX,
        };
        let sark::Host { app, ink, .. } = host;
        let mut after = self.owes();
        after.ends(self.is_shut() && self.is_asked);
        after.skip();
        let mut pen = after.pen(ink);
        pen.carrier.link = Some(&self.link);
        let is_whole = !self.after.left.has_body();
        let mut frame = Frame::<HEAD, TAIL>::new(self.came.len(), most, is_whole);
        let mut inner = frame.io(io, ())?;
        let step = A::flow(app, work, &mut inner, pen);
        let read = inner.taken() as usize;
        if let Some((head, body, tail)) = frame.seal(io, ()) {
            if let Wire::Sized(left) = &mut self.wire {
                *left -= body.len() as u64;
            }
            head.copy_from_slice(&size(body.len())[..HEAD]);
            tail.copy_from_slice(&b"\r\n"[..TAIL]);
        }
        self.came.leave(&mut io.input(), read);
        self.room = self.room.saturating_sub(read as u64);
        Some(step)
    }

    fn open<S, B>(
        &mut self,
        host: &mut sark::Host<S>,
        opening: reply::Opening,
        mut space: io::Space<'_, B>,
    ) -> Option<talk::Owed> {
        use crate::Said;
        use sark::reply::{Opened, Out};
        use std::mem::take;
        if take(&mut self.is_asked) && space.put(talk::CONTINUE).is_err() {
            return Some(talk::Owed::Close);
        }
        self.wire = if self.after.said.contains(Said::OLD) {
            Wire::Raw
        } else {
            Wire::Chunks
        };
        let is_quiet = self.after.said.contains(Said::SILENT);
        self.after.ends(is_quiet || self.wire == Wire::Raw);
        let pen = self.after.pen(&mut host.ink);
        match opening.send(Out::new(pen, &mut space)) {
            Opened::Flows(sent) if sent.is_out() => None,
            Opened::Flows(_) | Opened::Ends(_) => Some(talk::Owed::Close),
        }
    }

    fn end(&mut self, sent: reply::Sent) -> Option<talk::Owed> {
        let last = match self.wire {
            Wire::Shut => {
                self.after.ends(self.is_asked);
                self.after.skip();
                return self.after.follow(sent);
            }
            Wire::Raw => {
                self.after.ends(true);
                self.link.last(sent.is_lost())
            }
            Wire::Chunks if !sent.is_lost() => END,
            Wire::Sized(0) if !sent.is_lost() => b"",
            _ => return Some(talk::Owed::Close),
        };
        let last = reply::Load::Fixed(last).into();
        Some(talk::Owed::Sends(last, self.after, None))
    }
}

fn size(count: usize) -> [u8; 6] {
    use o3::proof::decimal::Printer;
    let [[a, b], [c, d]] = (count as u16).to_be_bytes().map(Printer::<u8>::hex);
    [a, b, c, d, b'\r', b'\n']
}
