use crate::shop;
use dope::{timer, wake};
use dope_manifold::io::{self, Protocol as _};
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

struct Wire<'d, 'b> {
    wake: wake::Wake<'d>,
    input: &'b mut [u8],
    output: &'b mut [u8],
    read: &'b mut u32,
    sent: &'b mut u32,
    echoed: &'b mut usize,
    is_ended: bool,
}

impl<'d> io::Io<'d> for Wire<'d, '_> {
    type Peer = ();
    type Brand = io::Apart;
    type Load = reply::Load;
    type Room<'r>
        = io::Space<'r, Self::Brand>
    where
        Self: 'r;

    fn now(&self) -> timer::Tick {
        dope_test::Clock::tick(0)
    }

    fn landed(&self) -> timer::Tick {
        self.now()
    }

    fn wake(&self) -> wake::Wake<'d> {
        self.wake
    }

    fn is_ended(&self) -> bool {
        self.is_ended
    }

    fn taken(&self) -> u32 {
        *self.read
    }

    fn spend(&mut self) -> Result<(), io::Stall<io::Apart>> {
        Ok(())
    }

    fn parts(&mut self, (): ()) -> (io::Input<'_>, io::Space<'_, io::Apart>) {
        let from = *self.read as usize;
        (
            io::Input::new(&mut self.input[from..], self.read),
            io::Space::new(self.output, self.sent),
        )
    }

    fn echo(&mut self, (): (), count: usize) -> Result<usize, io::Stall<io::Apart>> {
        let (mut input, mut space) = self.parts(());
        let count = space.pour(&input.bytes()[..count])?;
        input.take(count);
        *self.echoed += count;
        Ok(count)
    }

    fn fin(&mut self) {}
}

/// a connection without a socket
pub(super) struct Lane {
    host: sark::Host<shop::Hold>,
    work: <Server as io::Protocol<'static>>::Work,
    server: Server,
    bell: wake::Bell,
    output: Vec<u8>,
}

impl Lane {
    pub(super) fn new() -> Self {
        Self::with(WINDOW)
    }

    /// the wire takes so many bytes at a time
    pub(super) fn with(room: usize) -> Self {
        use dope_manifold::io::Origin;
        use sark::{Clock, press::Press};
        let mut host = sark::Host::new(
            shop::Hold::default(),
            Press::new(1).expect("press"),
            Clock::new(dope_test::Clock::tick(0)),
        );
        let from = Origin {
            leaf: None,
            door: 0,
            peer: None,
            alpn: None,
        };
        Self {
            server: Server::open(&mut host, &mut (), from),
            host,
            work: (None, ()),
            bell: wake::Bell::new().expect("bell"),
            output: vec![0; room],
        }
    }

    fn turn(&mut self, window: &mut Vec<u8>, is_ended: bool, said: &mut Said) {
        loop {
            use dope_manifold::{
                io::{Step, Turn},
                keep::Work,
            };
            let [mut read, mut sent] = [0; 2];
            let answer = self.server.turn(Turn {
                hold: &mut (),
                work: Work::Kept(&mut self.work),
                host: &mut self.host,
                io: Wire {
                    wake: self.bell.wake(0),
                    input: window,
                    output: &mut self.output,
                    read: &mut read,
                    sent: &mut sent,
                    echoed: &mut said.echoed,
                    is_ended,
                },
            });
            let Ok(step) = answer.map(|answer| answer.open().step());
            window.drain(..read as usize);
            said.bytes.extend(&self.output[..sent as usize]);
            if step == Step::Close {
                said.is_shut = true;
                return;
            }
            let is_again = matches!(step, Step::Again(_));
            if !is_again && (window.is_empty() || read == 0 && sent == 0) {
                said.is_shut = is_ended;
                return;
            }
        }
    }

    /// a text comes in steps of so many bytes, over and over, then nothing more
    pub(super) fn run(mut self, text: &[u8], steps: &[usize]) -> Said {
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
            self.turn(&mut window, false, &mut said);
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
