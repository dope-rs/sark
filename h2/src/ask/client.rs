use crate::ask::{self, link};
use dope::{queue, timer};
use dope_manifold::io;
use sark::{pack::rows, reply};
use std::num;

/// so many frames are read before others have their turn
const FRAMES: u32 = 16;

const PING: [u8; crate::Frame::HEAD + 8] = {
    use crate::frame::kind;
    let mut ping = [0; crate::Frame::HEAD + 8];
    let head = crate::Frame::head(kind::PING, 0, 0, 8);
    ping.split_at_mut(head.len()).0.copy_from_slice(&head);
    ping
};

/// one connection of HTTP/2 from the side that asks; `T` is what its user keeps of each request
pub struct Client<T> {
    link: ask::Link<T>,
    pulse: ask::Pulse,
    /// the stream whose answer has ended with what was said last
    over: Option<num::NonZeroU32>,
    /// so many frames before others have their turn
    left: u32,
}

impl<T> Default for Client<T> {
    fn default() -> Self {
        Self {
            link: ask::Link::default(),
            pulse: ask::Pulse::NEW,
            over: None,
            left: FRAMES,
        }
    }
}

impl<T> Client<T> {
    /// the longest frame that is read
    pub const RX: usize = crate::Frame::MOST;
    /// the bytes of one turn; a body in memory of its own is none of them
    pub const TX: usize = crate::SENDS;

    /// what a connection says first
    pub fn begin<'w>(&mut self, out: &mut impl io::Out<'w, reply::Owed>) -> Result<(), io::Step> {
        if self.link.roll.is_new() {
            use crate::ask::hello::HELLO;
            if out.space().put(&HELLO).is_err() {
                return Err(out.tide().full());
            }
            self.link.roll.hello();
        }
        Ok(())
    }

    /// the peer has said its settings: it speaks HTTP/2
    pub fn is_met(&self) -> bool {
        self.link.roll.is_met()
    }

    /// no request goes out any more, those that are out may still be answered
    pub const fn is_shut(&self) -> bool {
        self.link.roll.end().is_some()
    }

    pub fn is_empty(&self) -> bool {
        self.link.line.is_empty()
    }

    /// may one more request go out now? none while the peer is in doubt
    pub fn is_free(&self) -> bool {
        self.link.roll.is_free(self.link.line.len()) && !self.pulse.is_open()
    }

    /// the place for the head of the next request
    pub fn block<'a>(&self, space: queue::Space<'a>) -> crate::Block<'a> {
        let stream = self.link.roll.next();
        crate::Block::new(space, stream, self.link.encoder.update())
    }

    /// that head is out; `limit` is what its answer may have, `is_bare`: that has no body, whatever it says
    pub fn asked(
        &mut self,
        own: T,
        load: Option<reply::Owed>,
        (limit, is_bare): (u32, bool),
        now: timer::Tick,
    ) {
        use crate::{ask::Asked, line::Fresh};
        self.link.encoder.sent();
        let window = self.link.settings.window;
        let row = Asked::new(own, load, (limit, is_bare), (window, now));
        if let Some(stream) = Fresh::new(self.link.roll.next(), 0) {
            self.link.line.push(stream, row);
        }
        self.link.roll.open();
    }

    /// what is asked now, the oldest first
    pub fn each(&self) -> impl Iterator<Item = (num::NonZeroU32, &T)> {
        let rows = self.link.line.iter();
        rows.map(|(stream, row)| (*stream, &row.own))
    }

    /// nobody waits for this answer any more; the others hear nothing of it
    pub fn give(
        &mut self,
        stream: num::NonZeroU32,
        space: &mut queue::Space<'_>,
    ) -> Result<Option<T>, queue::Full> {
        let Some((at, row)) = self.link.line.find(stream) else {
            return Ok(None);
        };
        space.put(&crate::Frame::reset(stream, crate::Code::Cancel))?;
        self.pulse.given(row.since);
        Ok(self.link.line.take(at).map(|(_stream, row)| row.own))
    }

    /// all that are asked now: none of them has an answer any more
    pub fn drain(&mut self) -> impl Iterator<Item = T> {
        use std::iter::from_fn;
        from_fn(|| self.link.line.take(0).map(|(_stream, row)| row.own))
    }

    /// says why a connection ends
    pub fn bye(code: crate::Code) -> [u8; crate::Frame::HEAD + 8] {
        crate::Frame::goaway(0, code)
    }

    /// the next that a request has to hear; a step: no whole frame is left, or no room for what we owe the peer
    pub fn hear<'w, O: io::Out<'w, reply::Owed>>(
        &mut self,
        wire: &mut io::Io<'w, '_, O>,
        rows: &mut rows::Rows,
    ) -> Result<Result<crate::Event<'_, 'w, T>, io::Step>, crate::Code> {
        if let Some(landed) = wire.seen.landed {
            self.pulse.came(landed);
        }
        if self.pulse.is_slow(wire.seen.now) {
            self.link.roll.shut(u32::MAX, crate::Code::Cancel);
        }
        loop {
            match self.next(wire, rows)? {
                Ok(Some(said)) => return self.tell(said, wire.out.space()).map(Ok),
                Ok(None) => {}
                Err(step) => return Ok(Err(step)),
            }
        }
    }

    /// what comes next, and for the request in which place
    fn next<'w, O: io::Out<'w, reply::Owed>>(
        &mut self,
        wire: &mut io::Io<'w, '_, O>,
        rows: &mut rows::Rows,
    ) -> Result<Result<Option<(usize, link::Heard<'w>)>, io::Step>, crate::Code> {
        use crate::ROOM;
        if wire.out.space().spare() < ROOM {
            return Ok(Err(wire.out.tide().full()));
        }
        let line = &self.link.line;
        if let Some((at, _asked)) = self.over.take().and_then(|stream| line.find(stream)) {
            return Ok(Ok(Some((at, link::Heard::Over))));
        }
        if let Some((last, code)) = self.link.roll.end()
            && let Some((stream, _asked)) = line.iter().last()
            && stream.get() > last
        {
            use crate::Cut;
            let heard = link::Heard::Cut(Cut::Never(code), None);
            return Ok(Ok(Some((line.len() - 1, heard))));
        }
        if self.left == 0 {
            if wire.units.spend().is_err() {
                return Ok(Err(io::Step::Spent));
            }
            self.left = FRAMES;
        }
        self.left -= 1;
        let read = self.link.read(wire, rows).map_err(|fault| fault.code)?;
        if read.is_some() {
            self.pulse.came(wire.seen.now);
        }
        Ok(read.ok_or(io::Step::Read))
    }

    /// says it to that request, which is gone if nothing comes behind it
    fn tell<'w>(
        &mut self,
        (at, heard): (usize, link::Heard<'w>),
        mut space: queue::Space<'_>,
    ) -> Result<crate::Event<'_, 'w, T>, crate::Code> {
        const LOST: crate::Code = crate::Code::Internal;
        let line = &mut self.link.line;
        let (why, code) = match heard {
            link::Heard::Head((status, lines), is_last) => {
                let (stream, row) = line.at(at).ok_or(LOST)?;
                self.over = is_last.then_some(stream);
                return Ok(crate::Event::Head(&mut row.own, status, lines));
            }
            link::Heard::Part(part, is_last) => {
                let (stream, row) = line.at(at).ok_or(LOST)?;
                self.over = is_last.then_some(stream);
                return Ok(crate::Event::Part(&mut row.own, part));
            }
            link::Heard::Over => (None, None),
            link::Heard::Cut(why, code) => (Some(why), code),
        };
        let (stream, row) = line.take(at).ok_or(LOST)?;
        // whoever has his answer sends no more of his request
        let is_left = why.is_none() && row.load.is_some();
        if let Some(code) = code.or(is_left.then_some(crate::Code::Cancel)) {
            let sent = space.put(&crate::Frame::reset(stream, code));
            sent.map_err(|_full| LOST)?;
        }
        Ok(match why {
            Some(why) => crate::Event::Cut(row.own, why),
            None => crate::Event::End(row.own),
        })
    }

    /// what may go out now of the bodies that wait, the oldest first, and what the connection waits for then
    pub fn goes<'w, O: io::Out<'w, reply::Owed>>(
        &mut self,
        wire: &mut io::Io<'w, '_, O>,
    ) -> io::Pause {
        use crate::ask::pulse::Beat;
        if let Err(step) = self.link.goes(wire) {
            return step.into();
        }
        let now = wire.seen.now;
        let since = self.link.line.iter().next();
        let since = since.map(|(_stream, row)| row.since);
        let due = match self.pulse.beat(since, now) {
            Beat::Calm(due) => due,
            // it was asked and says nothing: it is gone
            Beat::Dead => return io::Step::Close.into(),
            Beat::Ask => {
                if wire.out.space().put(&PING).is_err() {
                    return wire.out.tide().full().into();
                }
                self.pulse.ask(now)
            }
        };
        if self.is_empty() && !self.pulse.is_open() {
            io::Step::Rest.by(due)
        } else {
            io::Step::Read.by(due)
        }
    }
}
