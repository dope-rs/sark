use crate::{client, frame, inbox, role, upgrade};
use dope::{queue, timer};
use dope_manifold::io;
use std::num;

pub struct Socket {
    inbox: inbox::Inbox<role::Client>,
    stage: Stage,
}

enum Stage {
    Wait(upgrade::Key),
    Open,
    Close(crate::Close),
    Over(Option<crate::Close>),
}

impl Socket {
    pub fn new(mut keys: client::Keys, most: usize, room: u32) -> (Self, upgrade::Key) {
        use dope::timer::Span;
        use dope_manifold::io::Public;
        const READ: Span = <Public as io::Pace>::READ;
        let key = keys.key();
        let socket = Self {
            inbox: inbox::Inbox::new(keys, most, room, READ),
            stage: Stage::Wait(key),
        };
        (socket, key)
    }

    pub const fn is_open(&self) -> bool {
        matches!(self.stage, Stage::Open)
    }

    /// a message has begun, and has no end yet
    pub const fn is_amid(&self) -> bool {
        self.inbox.is_amid()
    }

    pub const fn over(&self) -> Option<client::Over> {
        match self.stage {
            Stage::Wait(_) | Stage::Open => None,
            Stage::Close(code) => Some(client::Over::Closed(Some(code))),
            Stage::Over(code) => Some(client::Over::Closed(code)),
        }
    }

    pub const fn close(&mut self, code: crate::Close) {
        self.stage = Stage::Close(code);
    }

    pub const fn say<'a>(&'a mut self, space: queue::Space<'a>) -> client::Say<'a> {
        client::Say {
            keys: &mut self.inbox.pen,
            space,
        }
    }

    /// `text` in frames of at most `most` bytes, behind what stands in `out`
    pub fn parts(&mut self, text: &str, most: num::NonZeroUsize, out: &mut Vec<u8>) {
        let mut rest = text.as_bytes();
        let mut kind = frame::Kind::Text;
        loop {
            let (part, left) = rest.split_at(rest.len().min(most.get()));
            role::Client::part(&mut self.inbox.pen, kind, left.is_empty(), out, part);
            if left.is_empty() {
                return;
            }
            (kind, rest) = (frame::Kind::More, left);
        }
    }

    pub fn hear<'a>(
        &mut self,
        input: &mut io::Input<'a>,
        space: &mut queue::Space<'_>,
        seen: &io::Seen<'_, '_>,
    ) -> Result<client::News<'a>, client::Stop> {
        let landed = seen.landed.unwrap_or(seen.now);
        loop {
            use crate::inbox::Stop;
            match self.stage {
                Stage::Open => match self.inbox.next(input, space, seen) {
                    Ok(next) => match self.read(next, input, landed) {
                        Ok(news) => return news.map_err(client::Stop::More),
                        Err(code) => self.stage = Stage::Close(code),
                    },
                    Err(Stop::Full) => return Err(client::Stop::Full),
                    Err(Stop::Over(code)) => self.stage = Stage::Over(code),
                    Err(Stop::Fault(code)) => self.stage = Stage::Close(code),
                },
                Stage::Wait(key) => return self.begin(&key, input),
                Stage::Close(code) => self.end(code, space)?,
                Stage::Over(_) => return Err(client::Stop::Over),
            }
        }
    }

    #[cold]
    fn begin<'a>(
        &mut self,
        key: &upgrade::Key,
        input: &mut io::Input<'a>,
    ) -> Result<client::News<'a>, client::Stop> {
        use crate::client::told::read;
        if read(input, key)? {
            self.stage = Stage::Open;
            Ok(client::News::Open)
        } else if input.bytes().len() < self.inbox.room as usize {
            Err(client::Stop::More(timer::Due::NONE))
        } else {
            use crate::client::Fault;
            use sark::Refusal;
            Err(client::Over::from(Fault::Wire(Refusal::Head)).into())
        }
    }

    #[cold]
    fn end(
        &mut self,
        code: crate::Close,
        space: &mut queue::Space<'_>,
    ) -> Result<(), client::Stop> {
        use crate::role::Role as _;
        let sent = role::Client::write(
            &mut self.inbox.pen,
            frame::Kind::Close,
            space,
            &code.bytes(),
        );
        sent.map_err(|_full| client::Stop::Full)?;
        self.stage = Stage::Over(Some(code));
        Ok(())
    }

    fn read<'a>(
        &mut self,
        next: inbox::Next<role::Client>,
        input: &mut io::Input<'a>,
        landed: timer::Tick,
    ) -> Result<Result<client::News<'a>, timer::Due>, crate::Close> {
        let message = match next {
            inbox::Next::More(due) => return Ok(Err(due)),
            inbox::Next::Whole => self.inbox.take(),
            inbox::Next::Front(front) => match input.take(front.count()) {
                Some(bytes) if front.kind == frame::Kind::Pong => {
                    return Ok(Ok(client::News::Pong(front.open(bytes))));
                }
                Some(bytes) => Some(front.read(bytes)?),
                None => None,
            },
        };
        let news = message.map(|message| client::News::Message { message, landed });
        Ok(news.ok_or(timer::Due::NONE))
    }
}
