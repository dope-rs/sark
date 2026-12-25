use crate::ws;
use dope::queue;
use dope_fiber::file::pipe;
use dope_manifold::io;
use sark_ws::client;
use std::{mem, task};

/// what the machine wants before it goes on
enum Heard {
    /// a message; an empty one says that the connection stands
    Text(String),
    /// it has answered something, or read what is no message
    More,
    /// more bytes; whether it is within a message
    Dry(bool),
    Over,
}

/// a connection, held by its two halves
pub(super) struct Both {
    socket: client::Socket,
    come: pipe::Come,
    out: pipe::Out,
    /// what has come, and how much of it is read
    kept: (Vec<u8>, usize),
    /// what the machine says by itself: the last pong, or the end
    owed: Vec<u8>,
    /// nothing is read before more has come; whether that is within a message
    dry: Option<bool>,
    /// why the server hears nothing any more; it may still speak
    mute: Option<pipe::Cut>,
}

impl Both {
    /// a pong or a close with its reason
    const ROOM: usize = 256;
    /// a longer frame is gathered part by part
    const NEAR: u32 = 65536;

    pub(super) fn new(
        pipe::Pipe { come, out }: pipe::Pipe,
        (host, path): (&str, &str),
        most: usize,
    ) -> Result<Self, ws::Over> {
        use dope::random::{Domain, Salt, Seed};
        use dope_fiber::file::Fault;
        use sark_ws::client::{Ask, Keys};
        const HEAD: usize = 512;
        let seed = Seed::new().map_err(|cause| pipe::Cut::File(Fault::File(cause.into())))?;
        let keys = Keys::new(Salt::from_seed(&seed, Domain::new(*b"ws masks", 0)));
        let (socket, key) = client::Socket::new(keys, most, Self::NEAR);
        let mut owed = vec![0; HEAD + host.len() + path.len()];
        let mut size = 0;
        let ask = Ask::new(queue::Space::new(&mut owed, &mut size), key);
        let lines = ask.get(host, path).and_then(|lines| lines.end());
        lines.map_err(|why| ws::Over::Refused(why.into()))?;
        owed.truncate(size as usize);
        Ok(Self {
            socket,
            come,
            out,
            kept: (Vec::new(), 0),
            owed,
            dry: Some(false),
            mute: None,
        })
    }

    /// until all is out that was said
    pub(super) fn flush(
        &mut self,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Result<(), ws::Over>> {
        loop {
            if let Some(why) = self.mute {
                return task::Poll::Ready(Err(why.into()));
            }
            match task::ready!(self.out.room(turn)) {
                Ok(_) if self.owed.is_empty() => return task::Poll::Ready(Ok(())),
                Ok(room) => room.fill(mem::take(&mut self.owed)),
                Err(why) => self.mute = Some(why),
            }
        }
    }

    /// a message, between two `flush`
    pub(super) fn say(&mut self, text: &str) {
        use std::num::NonZeroUsize;
        self.owed.reserve(text.len() + 16);
        self.socket.parts(text, NonZeroUsize::MAX, &mut self.owed);
    }

    /// the next message, `None` once the server has gone in good order
    pub(super) fn next(
        &mut self,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Result<Option<String>, ws::Over>> {
        loop {
            // what is owed goes along, and what comes does not wait for it
            let _ = self.flush(turn);
            if let Some(is_half) = self.dry {
                use dope_fiber::Op as _;
                use std::pin::Pin;
                let mut read = self.come.read().into_owned();
                let come = task::ready!(Pin::new(&mut read).poll(turn));
                let Some(bytes) = come? else {
                    let is_whole = !is_half && self.socket.is_open();
                    let how = if is_half {
                        ws::Over::Half
                    } else {
                        self.mute.unwrap_or(pipe::Cut::Lost).into()
                    };
                    return task::Poll::Ready(if is_whole { Ok(None) } else { Err(how) });
                };
                let (kept, at) = &mut self.kept;
                kept.drain(..mem::take(at));
                kept.extend(bytes);
                self.dry = None;
            }
            match self.hear(turn.seen)? {
                Heard::Text(text) => return task::Poll::Ready(Ok(Some(text))),
                Heard::More => {}
                Heard::Dry(is_half) => self.dry = Some(is_half),
                Heard::Over => {
                    // its close is answered before we go
                    let _ = task::ready!(self.flush(turn));
                    return task::Poll::Ready(self.over());
                }
            }
        }
    }

    fn over(&self) -> Result<Option<String>, ws::Over> {
        use sark_ws::{Close, client::Over};
        match self.socket.over() {
            Some(Over::Closed(Some(code))) if code != Close::NORMAL => Err(ws::Over::Closed(code)),
            _ if self.socket.is_amid() => Err(ws::Over::Half),
            _ => Ok(None),
        }
    }

    fn hear(&mut self, seen: &io::Seen<'_, '_>) -> Result<Heard, ws::Over> {
        use dope_manifold::io::Input;
        use sark_ws::{
            Message,
            client::{News, Stop},
        };
        let (kept, at) = &mut self.kept;
        let mut room = [0; Self::ROOM];
        let mut size = 0;
        let mut input = Input::new(&mut kept[*at..], 0);
        let mut space = queue::Space::new(&mut room, &mut size);
        let heard = match self.socket.hear(&mut input, &mut space, seen) {
            Ok(News::Open) => Ok(Heard::Text(String::new())),
            Ok(News::Message {
                message: Message::Text(text),
                ..
            }) => Ok(Heard::Text(text.into_owned())),
            Ok(News::Message { .. }) => Err(ws::Over::Binary),
            Ok(News::Pong(_)) | Err(Stop::Full) => Ok(Heard::More),
            Err(Stop::More(due)) => Ok(Heard::Dry(!due.is_none())),
            Err(Stop::Over) => Ok(Heard::Over),
            Err(Stop::Fault(why)) => Err(ws::Over::Refused(why)),
        };
        *at += input.at() as usize;
        if size != 0 {
            // of several pongs the last one is enough (RFC 6455, 5.5.3)
            self.owed.clear();
            self.owed.extend_from_slice(&room[..size as usize]);
        }
        heard
    }
}
