use crate::shop;
use dope::queue;
use dope_manifold::io::{self, Protocol as _};
use o3::data::bytes;
use sark::reply;

/// as the shell of TLS holds, more than a head may have
const WINDOW: usize = 34 << 10;

type Server = sark_h1::Server<shop::Shop, io::Public>;

/// what one connection has heard, but for the dates
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Said {
    pub(super) text: String,
    bytes: Vec<u8>,
    pub(super) is_shut: bool,
    /// bytes that went back out of the window
    pub(super) echoed: usize,
    /// how often it was asked for its body
    pub(super) asked: usize,
}

/// where its answers go: so many bytes at a time, and how many of them came back out of the window
struct Wire<'b> {
    output: &'b mut [u8],
    sent: &'b mut u32,
    echoed: &'b mut usize,
}

impl<'w> io::Out<'w, reply::Owed> for Wire<'_> {
    fn space(&mut self) -> queue::Space<'_> {
        queue::Space::new(self.output, self.sent)
    }

    fn near(&mut self, _: usize) -> queue::Space<'_> {
        queue::Space::new(self.output, self.sent)
    }

    fn send(&mut self, mut text: io::Text<'_, 'w, reply::Owed>) -> Result<(), io::Step> {
        let from = *self.sent;
        let said = text.copy(self.space());
        if matches!(text, io::Text::Came(..)) {
            *self.echoed += (*self.sent - from) as usize;
        }
        said.map_err(|_full| self.tide().full())
    }

    fn frame<const HEAD: usize>(
        &mut self,
        rest: &mut bytes::Rest<reply::Owed>,
        most: usize,
    ) -> Result<(&mut [u8; HEAD], usize), queue::Full> {
        io::Text::Load(rest).frame(self.space(), most)
    }

    fn tide(&mut self) -> io::Tide {
        if *self.sent == 0 {
            io::Tide::Clear
        } else {
            io::Tide::Busy
        }
    }

    fn fin(&mut self) {}
}

/// a connection without a socket
pub(super) struct Lane {
    host: sark::Host<shop::Hold>,
    work: <Server as io::Protocol<'static>>::Work,
    server: Server,
    turn: dope_test::Turn,
    output: Vec<u8>,
}

impl Lane {
    pub(super) fn new() -> Self {
        Self::with(WINDOW)
    }

    /// the wire takes so many bytes at a time
    pub(super) fn with(room: usize) -> Self {
        Self::open(room, None)
    }

    /// under TLS, and beside a door of HTTP/3
    pub(super) fn near() -> Self {
        use sark::head::Name;
        let line = reply::Line::new(Name::new("alt-svc"), "h3=\":443\"");
        Self::open(WINDOW, Some(Box::leak(Box::new(line))))
    }

    fn open(room: usize, alt: Option<&'static reply::Line>) -> Self {
        use dope_manifold::io::Origin;
        use sark::{Clock, press::Press};
        let mut host = sark::Host::new(
            shop::Hold::default(),
            Press::new(1).expect("press"),
            Clock::new(dope_test::Clock::tick(0)),
            1 << 20,
        );
        host.ink.clock.alt = alt;
        let from = Origin {
            leaf: None,
            door: 0,
            peer: None,
            alpn: alt.map(|_line| b"http/1.1".as_slice()),
        };
        Self {
            server: Server::open(&mut host, &mut (), from),
            host,
            work: (None, ()),
            turn: dope_test::Turn::new(),
            output: vec![0; room],
        }
    }

    /// its worker has nothing left to lend
    pub(super) fn poor() -> Self {
        Self {
            turn: dope_test::Turn::poor(),
            ..Self::new()
        }
    }

    fn turn(&mut self, window: &mut Vec<u8>, is_ended: bool, said: &mut Said) {
        let pass = self.turn.pass(dope_test::Clock::tick(0));
        loop {
            use dope_manifold::{
                io::{Input, Io, Seen, Turn, Units},
                keep::Work,
            };
            let mut sent = 0;
            let mut wire = Io {
                seen: Seen {
                    now: pass.now,
                    landed: None,
                    ended: is_ended,
                    part: 0,
                    row: 0,
                    pass: &pass,
                },
                units: &mut Units::new(1),
                input: Input::new(window, 0),
                out: Wire {
                    output: &mut self.output,
                    sent: &mut sent,
                    echoed: &mut said.echoed,
                },
            };
            let Ok(pause) = self.server.turn(Turn {
                hold: &mut (),
                work: Work::Kept(&mut self.work),
                host: &mut self.host,
                io: &mut wire,
            });
            let read = wire.input.at();
            let step = pause.step;
            window.drain(..read as usize);
            said.bytes.extend(&self.output[..sent as usize]);
            if step == io::Step::Close {
                said.is_shut = true;
                return;
            }
            let is_again = matches!(step, io::Step::Room | io::Step::Stuck | io::Step::Spent);
            if !is_again && (window.is_empty() || read == 0 && sent == 0) {
                said.is_shut = is_ended;
                return;
            }
        }
    }

    /// a text comes in steps of so many bytes, over and over, then nothing more
    pub(super) fn run(self, text: &[u8], steps: &[usize]) -> Said {
        self.land(text, steps, false)
    }

    /// all of a text and its peer's end in one landing
    pub(super) fn last(self, text: &[u8]) -> Said {
        self.land(text, &[text.len()], true)
    }

    fn land(mut self, text: &[u8], steps: &[usize], is_last: bool) -> Said {
        use std::mem::take;
        const GO: &str = "HTTP/1.1 100 Continue\r\n\r\n";
        let mut said = Said::default();
        let mut window = Vec::new();
        let mut rest = text;
        let mut steps = steps.iter().cycle();
        while !rest.is_empty() && !said.is_shut {
            let step = *steps.next().expect("step");
            let count = step.min(rest.len()).min(WINDOW - window.len());
            assert!(count != 0, "a full window that nobody reads");
            let (more, tail) = rest.split_at(count);
            window.extend_from_slice(more);
            rest = tail;
            self.turn(&mut window, is_last && rest.is_empty(), &mut said);
        }
        if !said.is_shut {
            let mut last = Said::default();
            self.turn(&mut window, true, &mut last);
            assert!(last.is_shut);
            said.bytes.extend(last.bytes);
        }
        let whole = String::from_utf8(take(&mut said.bytes)).expect("ascii");
        said.asked = whole.matches(GO).count();
        for part in whole.replace(GO, "").split_inclusive("\r\n") {
            if !part.starts_with("date: ") {
                said.text.push_str(part);
            }
        }
        said
    }
}
