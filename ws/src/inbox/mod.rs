use crate::{frame, role};
use dope::{queue, timer};
use dope_manifold::io;

mod held;
mod near;
mod next;
mod part;
mod stop;

pub use near::Near;
pub use next::Next;
pub use stop::Stop;

/// the messages of a peer, one after the other
pub struct Inbox<R: role::Role> {
    pub(crate) pen: R::Pen,
    pub(crate) room: u32,
    most: u32,
    held: held::Held,
    /// how long a message that is begun may rest, until when it does, and how much of it was there
    read: timer::Span,
    due: timer::Due,
    seen: u32,
}

impl<R: role::Role> Inbox<R> {
    pub fn new(pen: R::Pen, most: usize, room: u32, read: timer::Span) -> Self {
        Self {
            pen,
            room,
            most: most.min(u32::MAX as usize) as u32,
            held: held::Held::None,
            read,
            due: timer::Due::NONE,
            seen: 0,
        }
    }

    pub(crate) const fn is_amid(&self) -> bool {
        matches!(self.held, held::Held::Part(_))
    }

    /// whatever its length, a message in one frame that is all there may be lent from the window
    #[inline(always)]
    pub fn near(&mut self, input: &io::Input<'_>) -> Near<R> {
        if !self.held.is_none() {
            return Near::More;
        }
        if input.is_empty() {
            return Near::Dry;
        }
        match frame::Front::parse(input.bytes()) {
            Ok(Some(front))
                if front.is_message()
                    && front.size <= self.most.into()
                    && front.count() <= input.bytes().len() =>
            {
                self.due = timer::Due::NONE;
                Near::Front(front)
            }
            _ => Near::More,
        }
    }

    pub fn next(
        &mut self,
        input: &mut io::Input<'_>,
        space: &mut queue::Space<'_>,
        seen: &io::Seen<'_, '_>,
    ) -> Result<Next<R>, Stop> {
        loop {
            use crate::frame::SHORT;
            let front = match self.front(input, seen)? {
                Next::Front(front) if front.kind.is_asking() => front,
                next => return Ok(next),
            };
            let mut body = [0; SHORT as usize];
            let body = front.copy(input.bytes(), &mut body);
            if front.kind == frame::Kind::Ping {
                R::write(&mut self.pen, frame::Kind::Pong, space, body)?;
                input.take(front.count());
            } else {
                let (code, _) = crate::Close::read(body)?;
                R::write(&mut self.pen, frame::Kind::Close, space, body)?;
                input.take(front.count());
                return Err(Stop::Over(code));
            }
        }
    }

    fn wait(&mut self, input: &io::Input<'_>, now: timer::Tick) -> Result<Next<R>, crate::Close> {
        let seen = (self.held.size() + input.bytes().len()) as u32;
        if input.is_empty() && self.held.is_none() {
            self.due = timer::Due::NONE;
        } else if self.due.is_none() || seen != self.seen {
            self.seen = seen;
            self.due = now.after(self.read);
        } else if self.due.is_past(now) {
            return Err(crate::Close::POLICY);
        }
        Ok(Next::More(self.due))
    }

    fn front(
        &mut self,
        input: &mut io::Input<'_>,
        seen: &io::Seen<'_, '_>,
    ) -> Result<Next<R>, crate::Close> {
        let (now, most) = (seen.now, self.most as usize);
        loop {
            match &mut self.held {
                held::Held::None => {}
                held::Held::Given { .. } => self.held = held::Held::None,
                held::Held::Whole(..) => return Ok(Next::Whole),
                held::Held::Part(part) => {
                    part.fill(input, seen);
                    if part.left != 0 {
                        return self.wait(input, now);
                    }
                    if part.is_last {
                        let (message, loan) = part.whole()?;
                        self.held = held::Held::Whole(message, loan);
                        return Ok(Next::Whole);
                    }
                }
            }
            let there = input.bytes().len();
            let front = match frame::Front::<R>::parse(input.bytes())? {
                Some(front) if usize::from(front.skip) <= there => front,
                _ => return self.wait(input, now),
            };
            let is_all = front.count() <= there;
            if !front.kind.is_control() {
                let is_more = front.kind == frame::Kind::More;
                if is_more == self.held.is_none() {
                    return Err(crate::Close::PROTOCOL);
                }
                if front.size > (most - self.held.size()) as u64 {
                    return Err(crate::Close::LARGE);
                }
                if !front.is_message() || !is_all && front.count() > self.room as usize {
                    let head = input.take(front.skip.into()).unwrap_or_default();
                    match &mut self.held {
                        held::Held::Part(part) => part.more(&front, head, most),
                        _ => {
                            use crate::inbox::part::Part;
                            self.held = held::Held::Part(Part::new(&front, head, most));
                        }
                    }
                    continue;
                }
            }
            if !is_all {
                return self.wait(input, now);
            }
            if self.held.is_none() {
                self.due = timer::Due::NONE;
            }
            return Ok(Next::Front(front));
        }
    }

    /// a message that came in parts; it borrows from nobody
    pub fn take<'l>(&mut self) -> Option<crate::Message<'l>> {
        use std::mem::replace;
        match replace(&mut self.held, held::Held::None) {
            held::Held::Whole(message, loan) => {
                self.due = timer::Due::NONE;
                self.held = match loan {
                    Some(loan) => held::Held::Given { _loan: loan },
                    None => held::Held::None,
                };
                Some(message)
            }
            held => {
                self.held = held;
                None
            }
        }
    }
}
