use crate::talk;
use dope_manifold::io;
use std::ops;

/// what is still to come of the frame that was read last
enum Rest {
    Data(u64),
    Skip(u64),
    /// nobody reads the body, whatever comes of it
    Never,
}

/// how far a body has been read: its text lies in front of the input, joined
pub(crate) struct Body {
    rest: Rest,
    /// so much of it is still to come, if its head said it
    left: Option<u64>,
    /// so much of it may be read
    most: usize,
    is_over: bool,
    pub text: io::Joined,
}

fn trailers(block: &[u8]) -> Result<(), talk::Fault> {
    use crate::qpack::Block;
    use sark::{
        head::Paths,
        pack::rows::{Pad, Rows, Section, Tally},
    };
    let (mut rows, mut tally) = (Box::<Rows>::default(), Tally::default());
    let mut text = Pad::default();
    let place = (&mut *rows, &mut tally);
    let read = Block::new(block).and_then(|block| block.read(&mut text, place, &Paths::NONE));
    read.map_err(crate::Code::from)?;
    Ok(Section::new(&rows, &text, &tally).trailers()?)
}

impl Body {
    pub(crate) fn new(left: Option<u64>, most: usize) -> Self {
        Self {
            rest: Rest::Skip(0),
            left,
            most,
            is_over: false,
            text: io::Joined::default(),
        }
    }

    /// one that lies where it is
    pub(crate) fn unread() -> Self {
        Self {
            rest: Rest::Never,
            ..Self::new(None, 0)
        }
    }

    pub(crate) const fn is_unread(&self) -> bool {
        matches!(self.rest, Rest::Never)
    }

    /// joins all that has come, as far as it is right; was that the end of it
    pub(crate) fn join(
        &mut self,
        input: &mut io::Input<'_>,
        ended: bool,
    ) -> Result<bool, talk::Fault> {
        if self.is_unread() {
            return Ok(true);
        }
        while self.next(input, ended)?.is_continue() {}
        if ended && self.left.is_some_and(|left| left != 0) {
            // less than it said: nobody sees the rest of it
            self.text.leave(input, self.text.len());
            return Err(crate::Code::Message.into());
        }
        if self.text.is_empty() {
            self.text.close(input);
        }
        Ok(ended)
    }

    /// what may still come of it or lies here unread
    pub(crate) fn left(&self) -> u64 {
        let frame = match self.rest {
            Rest::Data(rest) => rest,
            Rest::Skip(_) | Rest::Never => 0,
        };
        self.left.map_or(self.most as u64, |left| {
            left + frame + self.text.len() as u64
        })
    }

    /// how far ahead its peer may send: the window of every stream, and its share of what is left
    pub(crate) fn window(&self, room: &sark::Room) -> u32 {
        use sark::Pile;
        let share = match room {
            sark::Room::Has(_) => room.window().min(self.left()),
            _ => 0,
        };
        Pile::FREE.saturating_add(share).min(u32::MAX.into()) as u32
    }

    /// the first `count` bytes of the text, which are read now
    pub(crate) fn leave<'w>(&mut self, input: &mut io::Input<'w>, count: usize) -> &'w mut [u8] {
        self.most -= count;
        self.text.leave(input, count)
    }

    /// the next piece of a frame, or the front of the next one, until nothing more has come
    fn next(
        &mut self,
        input: &mut io::Input<'_>,
        ended: bool,
    ) -> Result<ops::ControlFlow<()>, talk::Fault> {
        use crate::{Front, Kind};
        use sark::Refusal;
        let bytes = &input.bytes()[self.text.end()..];
        if let Rest::Data(rest @ 1..) | Rest::Skip(rest @ 1..) = &mut self.rest {
            let size = (*rest).min(bytes.len() as u64);
            if ended && size < *rest {
                return Err(crate::Code::Frame.into());
            }
            if size == 0 {
                return Ok(ops::ControlFlow::Break(()));
            }
            let (left, size) = (*rest - size, size as usize);
            if let Rest::Skip(rest) = &mut self.rest {
                *rest = left;
                self.text.pass(size);
            } else if self.text.len() + size > self.most {
                return Err(Refusal::Large.into());
            } else {
                self.rest = Rest::Data(left);
                self.text.join(input, 0..size, size);
            }
            return Ok(ops::ControlFlow::Continue(()));
        }
        let Some(header) = Front::read(bytes, ended)? else {
            return Ok(ops::ControlFlow::Break(()));
        };
        let size = match header.kind {
            Kind::Data if !self.is_over => {
                if let Some(left) = &mut self.left {
                    *left = left.checked_sub(header.size).ok_or(crate::Code::Message)?;
                }
                self.rest = Rest::Data(header.size);
                header.width
            }
            Kind::Headers if !self.is_over => {
                let whole = header.whole().ok_or(Refusal::Head)?;
                let Some(block) = bytes.get(header.width..whole) else {
                    return Ok(ops::ControlFlow::Break(()));
                };
                trailers(block)?;
                self.is_over = true;
                whole
            }
            Kind::Other => {
                self.rest = Rest::Skip(header.size);
                header.width
            }
            _ => return Err(crate::Code::Order.into()),
        };
        self.text.pass(size);
        Ok(ops::ControlFlow::Continue(()))
    }
}
