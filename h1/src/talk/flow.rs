use crate::talk;
use dope_manifold::io;
use sark::reply;
use std::{ops, rc};

/// the room that its opening needs
const OPENING: usize = 8 << 10;
const END: &[u8] = b"0\r\n\r\n";

/// a page that reads its body or writes its answer in pieces, or a file on its way
pub struct Flow {
    after: crate::After,
    /// what stands open of its body, in front of what nobody has read
    came: io::Joined,
    /// for a page that writes its answer itself
    link: Option<rc::Rc<sark::Link>>,
    wire: Wire,
    /// how long the line in front of its last piece was, and the next one's probably
    lead: usize,
    /// so much more its page takes of the body, if it reads that itself
    room: Option<u64>,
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
    /// `room` for a page that reads its body itself, `is_asked` if its peer waits for a word before it sends that
    pub(crate) fn new(
        after: crate::After,
        link: Option<rc::Rc<sark::Link>>,
        (room, is_asked): (Option<u64>, bool),
    ) -> Self {
        Self {
            after,
            came: io::Joined::default(),
            link,
            wire: Wire::Shut,
            lead: usize::MAX,
            room,
            is_asked,
            is_slow: false,
        }
    }

    pub(crate) fn rest(after: crate::After, size: u64) -> Self {
        Self {
            wire: Wire::Sized(size),
            ..Self::new(after, None, (None, false))
        }
    }

    pub(crate) fn is_shut(&self) -> bool {
        self.wire == Wire::Shut
    }

    pub(crate) fn turn<'w, 'd, A, O>(
        &mut self,
        host: &mut sark::Host<A::Host>,
        work: &mut A::Work,
        wire: &mut io::Io<'w, 'd, O>,
    ) -> ops::ControlFlow<sark::Pause, Next>
    where
        A: sark::App<'d>,
        O: io::Out<'w, reply::Owed>,
    {
        loop {
            use dope_manifold::io::Step;
            if self.is_shut()
                && wire.out.space().spare() < OPENING
                && wire.out.widen(&wire.seen).is_err()
            {
                return ops::ControlFlow::Break(wire.out.tide().full().into());
            }
            let fault = self.join(&mut wire.input, wire.seen.ended).err();
            if let Some(refusal) = fault
                && self.came.is_empty()
            {
                return ops::ControlFlow::Continue(self.fail(refusal));
            }
            let step = if self.wire == Wire::Chunks {
                self.run::<A, O, 2>(host, work, wire)
            } else {
                self.run::<A, O, 0>(host, work, wire)
            };
            let Some(step) = step else {
                return ops::ControlFlow::Continue(Ok(Some(talk::Owed::Close)));
            };
            let pause = match step {
                ops::ControlFlow::Continue(sent) => {
                    self.came.close(&mut wire.input);
                    self.after = self.owes();
                    return ops::ControlFlow::Continue(Ok(self.end(sent)));
                }
                ops::ControlFlow::Break(pause) => pause,
            };
            if let Some(opening) = self.link.as_ref().and_then(|link| link.take()) {
                if let Some(owed) = self.open(host, opening, wire) {
                    return ops::ControlFlow::Continue(Ok(Some(owed)));
                }
                continue;
            }
            self.is_slow = pause.step == Step::Read;
            if self.is_slow {
                if let Some(refusal) = fault {
                    return ops::ControlFlow::Continue(self.fail(refusal));
                }
                self.came.close(&mut wire.input);
                self.after.tell(&wire.seen);
                if self.is_asked {
                    self.is_asked = wire.out.space().put(talk::CONTINUE).is_err();
                }
            }
            if pause.step != Step::Room || wire.out.widen(&wire.seen).is_err() {
                return ops::ControlFlow::Break(pause);
            }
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
    fn join(&mut self, input: &mut io::Input<'_>, is_gone: bool) -> Result<(), sark::Refusal> {
        let Some(room) = self.room else {
            return Ok(());
        };
        let left = &mut self.after.left;
        let joined = left.join(input, &mut self.came, room);
        let is_bare = self.came.is_empty() && left.has_body();
        self.is_asked &= is_bare;
        if joined.is_ok() && is_gone && is_bare {
            return Err(sark::Refusal::Bad);
        }
        joined
    }

    /// what the head asks with all that its page has not read
    fn owes(&self) -> crate::After {
        let mut after = self.after;
        after.left.back(self.came.len() as u64);
        after
    }

    fn run<'w, 'd, A, O, const TAIL: usize>(
        &mut self,
        host: &mut sark::Host<A::Host>,
        work: &mut A::Work,
        wire: &mut io::Io<'w, 'd, O>,
    ) -> Option<ops::ControlFlow<sark::Pause, reply::Sent>>
    where
        A: sark::App<'d>,
        O: io::Out<'w, reply::Owed>,
    {
        use crate::body::Size;
        use dope_manifold::io::{Frame, Seen};
        let most = match self.wire {
            Wire::Sized(left) => left.min(usize::MAX as u64) as usize,
            _ => usize::MAX,
        };
        let head = if const { TAIL != 0 } {
            Size::room(wire.out.space().spare())
        } else {
            0
        };
        let sark::Host { app, ink, .. } = host;
        let mut after = self.owes();
        after.ends(self.is_shut() && self.is_asked);
        after.skip();
        let mut pen = after.pen(ink, &wire.seen);
        pen.carrier.link = self.link.as_deref();
        let from = wire.input.at();
        let mut inner = io::Io {
            seen: Seen {
                ended: self.room.is_none() || !self.after.left.has_body(),
                ..wire.seen
            },
            units: &mut *wire.units,
            input: wire.input.front(self.came.len())?,
            out: Frame::<O, 0, TAIL>::behind(&mut wire.out, most, (self.lead, head)),
        };
        let step = A::flow(app, work, &mut inner, pen);
        let read = (inner.input.at() - from) as usize;
        let size = inner.out.size();
        if size != 0 {
            if let Wire::Sized(left) = &mut self.wire {
                *left -= size as u64;
            }
            let line = const { TAIL != 0 }.then(|| Size::of(size));
            let line = line.as_ref().map_or(&b""[..], Size::as_ref);
            self.lead = line.len();
            inner.out.close(line, &b"\r\n"[..TAIL]).ok()?;
        }
        self.came.leave(&mut wire.input, read);
        self.room = self.room.map(|room| room.saturating_sub(read as u64));
        Some(step)
    }

    fn open<'w, 'd, S, O>(
        &mut self,
        host: &mut sark::Host<S>,
        opening: reply::Opening,
        wire: &mut io::Io<'w, 'd, O>,
    ) -> Option<talk::Owed>
    where
        O: io::Out<'w, reply::Owed>,
    {
        use crate::Said;
        use sark::reply::{Opened, Out};
        use std::mem::take;
        let mut space = wire.out.space();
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
        let pen = self.after.pen(&mut host.ink, &wire.seen);
        match opening.send(Out::new(pen, space)) {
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
                let link = self.link.as_ref();
                link.map_or(&b""[..], |link| link.last(sent.is_lost()))
            }
            Wire::Chunks if !sent.is_lost() => END,
            Wire::Sized(0) if !sent.is_lost() => b"",
            _ => return Some(talk::Owed::Close),
        };
        let last = reply::Owed::from(last).into();
        Some(talk::Owed::Sends(last, self.after, None))
    }
}
