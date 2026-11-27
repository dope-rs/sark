use std::convert::Infallible;
use sark_grpc::server::runtime::{
    run::{Business, Start},
    state::{Store, active, storage::raw::Lazy},
};
use sark_h2::server::app;
use std::{
    cell::Cell,
    io::{self, Write},
    net::TcpStream,
    task::Poll,
};

use dope_test::harness::{
    observe::VecCellExt as _,
    signals::{LocalGate, Progress},
};
use sark_core::manifold::stream::Boundary;
use sark_grpc::{
    Code, Status,
    message,
    metadata,
    protocol::request,
    server::service::{
        self,
        handler::{self, OutputState},
        timers,
    },
};
use sark_h2::{
    ClientRole,
    conn::{self, DataOutcome, event, machine::Connection},
    stream::Id,
};
use sark_http::field::{self, Entry, Lower, Pseudo, Value};

use crate::common::codec::Bytes;

pub const BURST: usize = 1_024;
pub const FLOOD: &[u8] = b"/fair/Flood";
pub const OTHER_FLOOD: &[u8] = b"/fair/Other";
pub const CHECK: &[u8] = b"/fair/Probe";
pub const PROBE: &[u8] = b"probe";
pub const HELD: &[u8] = b"/fair/Held";
pub const OUTPUT_BYTES: usize = 32_768;

#[derive(Default)]
pub struct OutputTrace {
    pub produced: [Cell<usize>; 2],
    pub blocked: Cell<usize>,
    pub resumed: Cell<Option<usize>>,
    pub failed: Cell<bool>,
    pub armed: Cell<bool>,
    pub unfair: Cell<bool>,
    competing: bool,
    last: Cell<Option<usize>>,
}

impl OutputTrace {
    pub fn new(competing: bool) -> Self {
        Self {
            competing,
            ..Self::default()
        }
    }
}

impl Progress for OutputTrace {
    fn hits(&self) -> u32 {
        if self.failed.get() || self.unfair.get() {
            2
        } else {
            u32::from(self.blocked.get() == if self.competing { 2 } else { 1 })
                + u32::from(if self.competing {
                    self.produced.iter().all(|count| count.get() == BURST)
                } else {
                    self.resumed.get().is_some() && self.produced[0].get() == BURST
                })
        }
    }
}

pub struct OutputFairness<'a>(pub &'a OutputTrace);

#[derive(Default)]
pub struct OutputCall {
    remaining: usize,
    payload: Option<Vec<u8>>,
    index: usize,
    blocked: bool,
}

impl<'r, 'd, O> Business<'r, 'd, O> for OutputFairness<'_> {
    type Call = OutputCall;
    type Timer = timers::Off;
    type Storage = Lazy<Store<'r, 'd, Self::Call, Self::Timer>>;
    type Request = handler::Production;
    type Completion = Infallible;
    const BUFFERED: bool = false;
    const TASKS: bool = false;
    const COMPLETION: Option<Infallible> = None;

    fn start(
        &mut self, _: &mut app::Turn<'_, '_, 'd, O>,
        head: request::Head, mut start: Start<'_, 'r, '_, 'd, Self::Call>,
    ) {
        let reply = start.response();
        if head.path() == HELD {
            reply.push_message(vec![0; OUTPUT_BYTES / 2]);
            start.finish(OutputCall::default(), None, handler::Production::Idle);
            return;
        }
        start.finish(OutputCall {
            remaining: if head.path() == FLOOD || head.path() == OTHER_FLOOD {
                BURST
            } else {
                0
            },
            payload: (head.path() == CHECK).then(|| vec![1; OUTPUT_BYTES / 2]),
            index: usize::from(head.path() == OTHER_FLOOD),
            blocked: false,
        }, None, handler::Production::Ready);
    }

    fn frame(
        &mut self, _: &mut Self::Call, _: message::Frame<'d>,
        _: &mut service::Response<'_>,
    ) {
    }

    fn request(
        &mut self, _: &mut app::Turn<'_, '_, 'd, O>, _: active::Entry<'r>,
        _: &mut Self::Call, _: service::Request<'_, 'd>, _: &mut service::Response<'_>,
    ) -> handler::Production {
        handler::Production::Idle
    }

    fn produce(
        &mut self, call: &mut Self::Call,
        _: &mut timers::Output<'_, 'r, 'd, Self::Timer>,
        reply: &mut service::Response<'_>,
    ) -> handler::OutputState {
        let probe = call.payload.is_some();
        if !probe && call.remaining != 0 && self.0.competing && !self.0.armed.get() {
            return OutputState::Pending;
        }
        if probe || call.remaining != 0 {
            match reply.try_encode(&mut Bytes, call.payload.as_ref().unwrap_or(&Vec::new())) {
                Ok(Poll::Ready(())) => {
                    if probe {
                        call.payload.take();
                        self.0.resumed.set(Some(self.0.produced[0].get()));
                    } else {
                        if self.0.last.replace(Some(call.index)) == Some(call.index)
                            && self.0.competing
                            && self
                                .0
                                .produced
                                .iter()
                                .all(|count| (1..BURST).contains(&count.get()))
                        {
                            self.0.unfair.set(true);
                        }
                        call.remaining -= 1;
                        let count = &self.0.produced[call.index];
                        count.set(count.get() + 1);
                    }
                    return OutputState::Produced;
                }
                Ok(Poll::Pending) => {
                    if probe {
                        if !call.blocked {
                            self.0.blocked.set(self.0.blocked.get() + 1);
                            call.blocked = true;
                        }
                    } else {
                        self.0.failed.set(true);
                    }
                    return OutputState::Blocked;
                }
                Err(status) => {
                    self.0.failed.set(true);
                    reply.finish_with(status);
                    return OutputState::Complete;
                }
            }
        }
        reply.finish_with(Status::ok());
        OutputState::Complete
    }

    fn completed(&mut self, proof: Infallible, _: &mut Self::Call, _: &mut service::Response<'_>) {
        match proof {}
    }
}

#[derive(Clone, Debug)]
pub enum Event {
    First,
    Probe(usize),
    Done(usize),
    Buffered,
}

#[derive(Default)]
pub struct Trace {
    pub flood: Cell<usize>,
    pub events: Cell<Vec<Event>>,
    pub finished: LocalGate,
}

impl Progress for Trace {
    fn hits(&self) -> u32 {
        u32::from(!self.events.is_empty())
    }
}

pub struct Fairness<'a> {
    pub trace: &'a Trace,
    pub first: bool,
}

impl<'r, 'd, O> Business<'r, 'd, O> for Fairness<'_> {
    type Call = ();
    type Timer = timers::Off;
    type Storage = Lazy<Store<'r, 'd, Self::Call, Self::Timer>>;
    type Request = handler::Production;
    type Completion = Infallible;
    const BUFFERED: bool = false;
    const TASKS: bool = false;
    const COMPLETION: Option<Infallible> = None;

    fn start(
        &mut self, _: &mut app::Turn<'_, '_, 'd, O>,
        _: request::Head, start: Start<'_, 'r, '_, 'd, Self::Call>,
    ) {
        start.finish((), None, handler::Production::Idle);
    }

    fn frame(
        &mut self, _: &mut Self::Call, message: message::Frame<'d>,
        reply: &mut service::Response<'_>,
    ) {
        if message.is_empty() {
            let flood = self.trace.flood.get() + 1;
            self.trace.flood.set(flood);
            if flood == 1 && self.first {
                self.trace.events.push(Event::First);
            }
            if flood == BURST {
                self.trace.events.push(Event::Done(flood));
            }
            return;
        }
        let mut payload = Vec::with_capacity(message.len());
        for segment in message.payload.segments() {
            payload.extend_from_slice(segment);
        }
        self.trace.events.push(Event::Probe(self.trace.flood.get()));
        reply.push_message(payload);
    }

    fn trailers(
        &mut self, _: &mut Self::Call, _: metadata::Decoded,
        reply: &mut service::Response<'_>,
    ) {
        reply.finish_with(Status::ok());
        self.trace.finished.handle().hit();
    }

    fn request(
        &mut self, _: &mut app::Turn<'_, '_, 'd, O>, _: active::Entry<'r>,
        _: &mut Self::Call, _: service::Request<'_, 'd>, _: &mut service::Response<'_>,
    ) -> handler::Production {
        self.trace.events.push(Event::Buffered);
        handler::Production::Idle
    }

    fn completed(&mut self, proof: Infallible, _: &mut Self::Call, _: &mut service::Response<'_>) {
        match proof {}
    }
}

impl Fairness<'_> {
    pub fn try_headers<'a>(path: &'a [u8]) -> Result<[Entry<'a>; 6], field::Error> {
        Ok([
            Entry::pseudo(Pseudo::Method, field::literal!(Value::try_bytes(b"POST"))),
            Entry::pseudo(Pseudo::Scheme, field::literal!(Value::try_bytes(b"http"))),
            Entry::pseudo(Pseudo::Path, Value::try_bytes(path)?),
            Entry::pseudo(
                Pseudo::Authority,
                field::literal!(Value::try_bytes(b"localhost")),
            ),
            Entry::new(
                field::literal!(Lower::try_bytes(b"content-type")),
                field::literal!(Value::try_bytes(b"application/grpc+proto")),
            ),
            Entry::new(
                field::literal!(Lower::try_bytes(b"te")),
                field::literal!(Value::try_bytes(b"trailers")),
            ),
        ])
    }
}

pub trait Client {
    fn try_send_all(&mut self, stream: Id, bytes: &[u8]) -> Result<usize, conn::Error>;
    fn try_flush(&mut self, socket: &TcpStream) -> Result<(), io::Error>;
}

impl Client for Connection<'_, ClientRole> {
    fn try_send_all(&mut self, stream: Id, bytes: &[u8]) -> Result<usize, conn::Error> {
        let mut offset = 0;
        while offset < bytes.len() {
            let written = self
                .streams()
                .try_send(stream, &bytes[offset..], Boundary::End)?;
            match written {
                DataOutcome::Sent(written) => offset += written.get(),
                DataOutcome::Ended | DataOutcome::Blocked(_) => break,
            }
        }
        Ok(offset)
    }

    fn try_flush(&mut self, mut socket: &TcpStream) -> Result<(), io::Error> {
        loop {
            let bytes = self.output().first();
            if bytes.is_empty() {
                return Ok(());
            }
            let len = bytes.len();
            socket.write_all(bytes)?;
            self.transfer().drain(len);
        }
    }
    }

pub fn assert_replies<const N: usize>(
    client: &mut Connection<'_, ClientRole>,
    ids: &[Id; N],
    bodies: &mut [Vec<u8>; N],
    done: &mut [bool; N],
) {
    while let Some(item) = client.ingress().poll_event() {
        assert!(
            !matches!(&item, event::Event::StreamReset { .. }),
            "reply reset"
        );
        match item {
            event::Event::Data {
                stream_id: key,
                data,
                ..
            } => {
                let index = ids
                    .iter()
                    .position(|id| *id == key.id())
                    .expect("reply stream");
                for part in data.segments() {
                    bodies[index].extend_from_slice(part);
                }
            }
            event::Event::Headers {
                stream_id: key,
                head,
                boundary: Boundary::End,
                ..
            } => {
                let index = ids
                    .iter()
                    .position(|id| *id == key.id())
                    .expect("reply stream");
                assert!(!done[index], "terminal reply repeated");
                assert_eq!(
                    Status::from_fields(head.fields())
                        .expect("reply status")
                        .code(),
                    Code::Ok
                );
                done[index] = true;
            }
            _ => {}
        }
    }
}
