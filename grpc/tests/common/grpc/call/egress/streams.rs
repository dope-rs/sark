use std::convert::Infallible;
use sark_grpc::server::runtime::{
    run::{Business, Start},
    state::{Store, active, storage::raw::Lazy},
};
use sark_h2::server::app;
use std::{cell::Cell, collections::VecDeque, iter, time::Duration};

use dope_test::harness::{observe::VecCellExt as _, signals::LocalGateRef};
use sark_grpc::{
    Code, Codec, Status, message, metadata,
    protocol::request,
    server::service::{
        self,
        handler::{
            self, unary,
            output::{Bidi, Poll, Producer, Stream},
        },
        timers,
    },
};

use crate::common::codec::Bytes;

pub type Observed = Cell<Vec<(Vec<u8>, Option<Vec<u8>>, Result<(), metadata::Error>)>>;

pub struct Backpressure<'a>(pub &'a Observed, pub LocalGateRef<'a>);

pub struct Failure<'a>(pub &'a Cell<Vec<Vec<u8>>>);

pub struct AfterMessage;

pub struct Echo<'a>(pub Option<LocalGateRef<'a>>);

pub struct Early<'a>(pub BidiCounts<'a>);

pub struct Wake<'a>(pub BidiCounts<'a>);

pub struct Timed<'a>(pub &'a Cell<Vec<Vec<u8>>>, pub Counts<'a>);

pub struct Replies<'a> {
    next: u8,
    dropped: LocalGateRef<'a>,
}

impl Iterator for Replies<'_> {
    type Item = Vec<u8>;

    fn next(&mut self) -> Option<Self::Item> {
        let value = self.next;
        if value == 3 {
            return None;
        }
        self.next += 1;
        Some(vec![value; 8])
    }
}

impl Drop for Replies<'_> {
    fn drop(&mut self) {
        self.dropped.hit();
    }
}

pub struct Chat<'a> {
    messages: VecDeque<Vec<u8>>,
    input_closed: bool,
    dropped: Option<LocalGateRef<'a>>,
}

impl Bidi<Bytes> for Chat<'_> {
    fn message<'a, 'input: 'a>(
        &mut self,
        mut message: <Bytes as Codec>::Decode<'a, 'input>,
    ) {
        message.reverse();
        self.messages.push_back(message);
    }

    fn trailers(&mut self, _: metadata::Decoded) {
        self.input_closed = true;
    }
}

impl Stream for Chat<'_> {
    type Response = Vec<u8>;
    type Timer = timers::Off;

    fn poll(&mut self, _: &mut timers::Output<'_, '_, '_, Self::Timer>) -> Poll<Self::Response> {
        match self.messages.pop_front() {
            Some(message) => Poll::Message(message),
            None if self.input_closed => Poll::Complete,
            None => Poll::Pending,
        }
    }
}

impl Drop for Chat<'_> {
    fn drop(&mut self) {
        if let Some(dropped) = self.dropped {
            dropped.hit();
        }
    }
}

pub struct Terminal<'a> {
    dropped: LocalGateRef<'a>,
    ingress: &'a Cell<usize>,
    polls: &'a Cell<usize>,
    error: &'a Cell<Option<timers::Error>>,
}

impl Bidi<Bytes> for Terminal<'_> {
    fn message<'a, 'input: 'a>(&mut self, _: <Bytes as Codec>::Decode<'a, 'input>) {
        self.ingress.set(self.ingress.get() + 1);
    }

    fn trailers(&mut self, _: metadata::Decoded) {
        self.ingress.set(self.ingress.get() + 1);
    }
}

impl Stream for Terminal<'_> {
    type Response = Vec<u8>;
    type Timer = timers::On;

    fn poll(
        &mut self,
        output: &mut timers::Output<'_, '_, '_, Self::Timer>,
    ) -> Poll<Self::Response> {
        self.polls.set(self.polls.get() + 1);
        if let Err(error) = output.defer_for(Duration::from_millis(20)) {
            self.error.set(self.error.get().or(Some(error)));
        }
        Poll::Complete
    }
}

impl Drop for Terminal<'_> {
    fn drop(&mut self) {
        self.dropped.hit();
    }
}

pub struct BidiCounts<'a> {
    dropped: LocalGateRef<'a>,
    ingress: &'a Cell<usize>,
    polls: &'a Cell<usize>,
    error: &'a Cell<Option<timers::Error>>,
}

impl<'a> BidiCounts<'a> {
    pub fn new(
        dropped: LocalGateRef<'a>,
        ingress: &'a Cell<usize>,
        polls: &'a Cell<usize>,
        error: &'a Cell<Option<timers::Error>>,
    ) -> Self {
        Self {
            dropped,
            ingress,
            polls,
            error,
        }
    }
}

pub struct Counts<'a> {
    dropped: LocalGateRef<'a>,
    polls: &'a Cell<usize>,
    error: &'a Cell<Option<timers::Error>>,
}

impl<'a> Counts<'a> {
    pub fn new(
        dropped: LocalGateRef<'a>,
        polls: &'a Cell<usize>,
        error: &'a Cell<Option<timers::Error>>,
    ) -> Self {
        Self {
            dropped,
            polls,
            error,
        }
    }
}

pub struct Deferred<'a> {
    stage: u8,
    dropped: LocalGateRef<'a>,
    polls: &'a Cell<usize>,
    error: &'a Cell<Option<timers::Error>>,
}

impl<'a> Deferred<'a> {
    fn new(context: &Counts<'a>) -> Self {
        Self {
            stage: 0,
            dropped: context.dropped,
            polls: context.polls,
            error: context.error,
        }
    }
}

pub struct BidiDeferred<'a> {
    ingress: &'a Cell<usize>,
    output: Deferred<'a>,
}

impl Bidi<Bytes> for BidiDeferred<'_> {
    fn message<'a, 'input: 'a>(&mut self, _: <Bytes as Codec>::Decode<'a, 'input>) {
        self.ingress.set(self.ingress.get() + 1);
    }

    fn trailers(&mut self, _: metadata::Decoded) {
        self.ingress.set(self.ingress.get() + 1);
    }
}

impl Stream for BidiDeferred<'_> {
    type Response = Vec<u8>;
    type Timer = timers::On;

    fn poll(
        &mut self,
        output: &mut timers::Output<'_, '_, '_, Self::Timer>,
    ) -> Poll<Self::Response> {
        self.output.poll(output)
    }
}

impl Stream for Deferred<'_> {
    type Response = Vec<u8>;
    type Timer = timers::On;

    fn poll(
        &mut self,
        output: &mut timers::Output<'_, '_, '_, Self::Timer>,
    ) -> Poll<Self::Response> {
        self.polls.set(self.polls.get() + 1);
        match self.stage {
            0 => {
                self.stage = 1;
                for _ in 0..1_024 {
                    if let Err(error) = output.defer_for(Duration::from_millis(10)) {
                        self.error.set(self.error.get().or(Some(error)));
                        return Poll::Complete;
                    }
                }
                Poll::Pending
            }
            1 => {
                self.stage = 2;
                Poll::Message(b"wake".to_vec())
            }
            _ => Poll::Complete,
        }
    }
}

impl Drop for Deferred<'_> {
    fn drop(&mut self) {
        self.dropped.hit();
    }
}

impl<'r, 'd, O> Business<'r, 'd, O> for AfterMessage {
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
        head: request::Head, mut start: Start<'_, 'r, '_, 'd, Self::Call>,
    ) {
        let reply = start.response();
        if head.path() != b"/failure/initial" {
            reply.push_message(b"sent".to_vec());
        }
        start.finish((), None, handler::Production::Idle);
    }

    fn frame(
        &mut self, _: &mut Self::Call, _: message::Frame<'d>,
        reply: &mut service::Response<'_>,
    ) {
        if let Err(error) = reply.metadata_mut().push(b"x-late", b"invalid") {
            reply.finish_with(error.into());
        }
    }

    fn request(
        &mut self, _: &mut app::Turn<'_, '_, 'd, O>, _: active::Entry<'r>,
        _: &mut Self::Call, _: service::Request<'_, 'd>, _: &mut service::Response<'_>,
    ) -> handler::Production {
        handler::Production::Idle
    }

    fn completed(&mut self, proof: Infallible, _: &mut Self::Call, _: &mut service::Response<'_>) {
        match proof {}
    }
}
impl<'r, 'd, 'a, O> Business<'r, 'd, O> for Backpressure<'a> {
    type Call = Option<Producer<Replies<'a>>>;
    type Timer = timers::Off;
    type Storage = Lazy<Store<'r, 'd, Self::Call, Self::Timer>>;
    type Request = handler::Production;
    type Completion = Infallible;
    const BUFFERED: bool = true;
    const TASKS: bool = false;
    const COMPLETION: Option<Infallible> = None;

    fn start(
        &mut self, _: &mut app::Turn<'_, '_, 'd, O>,
        head: request::Head, start: Start<'_, 'r, '_, 'd, Self::Call>,
    ) {
        start.finish(None, Some(head), handler::Production::Idle);
    }

    fn request(
        &mut self, _: &mut app::Turn<'_, '_, 'd, O>, _: active::Entry<'r>,
        call: &mut Self::Call, input: service::Request<'_, 'd>, reply: &mut service::Response<'_>,
    ) -> handler::Production {
        let request = match unary::decode(&mut Bytes, input) {
            Ok(request) => request,
            Err(status) => {
                reply.finish_with(status);
                return handler::Production::Idle;
            }
        };
        let mut trailers = metadata::Metadata::new();
        let fields = reply.metadata_mut()
            .push(b"x-owner-initial", b"retained")
            .and_then(|()| trailers.push(b"x-owner-trailer", b"retained"));
        self.0.push((
            request.body,
            request.head.metadata().values(b"x-owner-request").next().map(<[u8]>::to_vec),
            fields,
        ));
        drop((request.head, request.trailers));
        *call = Some(Producer::new(
            Replies { next: 0, dropped: self.1 }, trailers, Status::ok(),
        ));
        handler::Production::Ready
    }

    fn produce(
        &mut self, call: &mut Self::Call,
        timer: &mut timers::Output<'_, 'r, 'd, Self::Timer>,
        reply: &mut service::Response<'_>,
    ) -> handler::OutputState {
        match call.as_mut() {
            Some(call) => call.turn(&mut Bytes, timer, reply),
            None => handler::OutputState::Complete,
        }
    }

    fn completed(&mut self, proof: Infallible, _: &mut Self::Call, _: &mut service::Response<'_>) {
        match proof {}
    }
}

impl<'r, 'd, 'a, O> Business<'r, 'd, O> for Failure<'a> {
    type Call = Option<Producer<iter::Empty<Vec<u8>>>>;
    type Timer = timers::Off;
    type Storage = Lazy<Store<'r, 'd, Self::Call, Self::Timer>>;
    type Request = handler::Production;
    type Completion = Infallible;
    const BUFFERED: bool = true;
    const TASKS: bool = false;
    const COMPLETION: Option<Infallible> = None;

    fn start(
        &mut self, _: &mut app::Turn<'_, '_, 'd, O>,
        head: request::Head, start: Start<'_, 'r, '_, 'd, Self::Call>,
    ) {
        start.finish(None, Some(head), handler::Production::Idle);
    }

    fn request(
        &mut self, _: &mut app::Turn<'_, '_, 'd, O>, _: active::Entry<'r>,
        call: &mut Self::Call, input: service::Request<'_, 'd>, reply: &mut service::Response<'_>,
    ) -> handler::Production {
        let request = match unary::decode(&mut Bytes, input) {
            Ok(request) => request,
            Err(status) => {
                reply.finish_with(status);
                return handler::Production::Idle;
            }
        };
        self.0.push(request.body);
        drop((request.head, request.trailers));
        *call = Some(Producer::new(
            iter::empty(), metadata::Metadata::new(), Status::from_code(Code::InvalidArgument),
        ));
        handler::Production::Ready
    }

    fn produce(
        &mut self, call: &mut Self::Call,
        timer: &mut timers::Output<'_, 'r, 'd, Self::Timer>,
        reply: &mut service::Response<'_>,
    ) -> handler::OutputState {
        match call.as_mut() {
            Some(call) => call.turn(&mut Bytes, timer, reply),
            None => handler::OutputState::Complete,
        }
    }

    fn completed(&mut self, proof: Infallible, _: &mut Self::Call, _: &mut service::Response<'_>) {
        match proof {}
    }
}

impl<'r, 'd, 'a, O> Business<'r, 'd, O> for Timed<'a> {
    type Call = Option<Producer<Deferred<'a>>>;
    type Timer = timers::On;
    type Storage = Lazy<Store<'r, 'd, Self::Call, Self::Timer>>;
    type Request = handler::Production;
    type Completion = Infallible;
    const BUFFERED: bool = true;
    const TASKS: bool = false;
    const COMPLETION: Option<Infallible> = None;

    fn start(
        &mut self, _: &mut app::Turn<'_, '_, 'd, O>,
        head: request::Head, start: Start<'_, 'r, '_, 'd, Self::Call>,
    ) {
        start.finish(None, Some(head), handler::Production::Idle);
    }

    fn request(
        &mut self, _: &mut app::Turn<'_, '_, 'd, O>, _: active::Entry<'r>,
        call: &mut Self::Call, input: service::Request<'_, 'd>, reply: &mut service::Response<'_>,
    ) -> handler::Production {
        let request = match unary::decode(&mut Bytes, input) {
            Ok(request) => request,
            Err(status) => {
                reply.finish_with(status);
                return handler::Production::Idle;
            }
        };
        self.0.push(request.body);
        drop((request.head, request.trailers));
        *call = Some(Producer::new(
            Deferred::new(&self.1), metadata::Metadata::new(), Status::ok(),
        ));
        handler::Production::Ready
    }

    fn produce(
        &mut self, call: &mut Self::Call,
        timer: &mut timers::Output<'_, 'r, 'd, Self::Timer>,
        reply: &mut service::Response<'_>,
    ) -> handler::OutputState {
        match call.as_mut() {
            Some(call) => call.turn(&mut Bytes, timer, reply),
            None => handler::OutputState::Complete,
        }
    }

    fn completed(&mut self, proof: Infallible, _: &mut Self::Call, _: &mut service::Response<'_>) {
        match proof {}
    }
}

impl<'r, 'd, 'a, O> Business<'r, 'd, O> for Echo<'a> {
    type Call = Producer<Chat<'a>>;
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
        start.finish(Producer::new(
            Chat { messages: VecDeque::new(), input_closed: false, dropped: self.0 },
            metadata::Metadata::new(), Status::ok(),
        ), None, handler::Production::Ready);
    }

    fn request(
        &mut self, _: &mut app::Turn<'_, '_, 'd, O>, _: active::Entry<'r>,
        _: &mut Self::Call, _: service::Request<'_, 'd>, reply: &mut service::Response<'_>,
    ) -> handler::Production {
        reply.finish_with(Status::from_code(Code::Internal));
        handler::Production::Idle
    }

    fn frame(
        &mut self, call: &mut Self::Call, frame: message::Frame<'d>,
        reply: &mut service::Response<'_>,
    ) {
        match Bytes.decode(&frame) {
            Ok(message) => call.source.message(message),
            Err(status) => reply.finish_with(status),
        }
    }

    fn trailers(
        &mut self, call: &mut Self::Call, trailers: metadata::Decoded,
        _: &mut service::Response<'_>,
    ) {
        call.source.trailers(trailers);
    }

    fn produce(
        &mut self, call: &mut Self::Call,
        timer: &mut timers::Output<'_, 'r, 'd, Self::Timer>,
        reply: &mut service::Response<'_>,
    ) -> handler::OutputState {
        call.turn(&mut Bytes, timer, reply)
    }

    fn completed(&mut self, proof: Infallible, _: &mut Self::Call, _: &mut service::Response<'_>) {
        match proof {}
    }
}

impl<'r, 'd, 'a, O> Business<'r, 'd, O> for Early<'a> {
    type Call = Producer<Terminal<'a>>;
    type Timer = timers::On;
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
        start.finish(Producer::new(
            Terminal {
                dropped: self.0.dropped,
                ingress: self.0.ingress,
                polls: self.0.polls,
                error: self.0.error,
            },
            metadata::Metadata::new(), Status::ok(),
        ), None, handler::Production::Ready);
    }

    fn request(
        &mut self, _: &mut app::Turn<'_, '_, 'd, O>, _: active::Entry<'r>,
        _: &mut Self::Call, _: service::Request<'_, 'd>, reply: &mut service::Response<'_>,
    ) -> handler::Production {
        reply.finish_with(Status::from_code(Code::Internal));
        handler::Production::Idle
    }

    fn frame(
        &mut self, call: &mut Self::Call, frame: message::Frame<'d>,
        reply: &mut service::Response<'_>,
    ) {
        match Bytes.decode(&frame) {
            Ok(message) => call.source.message(message),
            Err(status) => reply.finish_with(status),
        }
    }

    fn trailers(
        &mut self, call: &mut Self::Call, trailers: metadata::Decoded,
        _: &mut service::Response<'_>,
    ) {
        call.source.trailers(trailers);
    }

    fn produce(
        &mut self, call: &mut Self::Call,
        timer: &mut timers::Output<'_, 'r, 'd, Self::Timer>,
        reply: &mut service::Response<'_>,
    ) -> handler::OutputState {
        call.turn(&mut Bytes, timer, reply)
    }

    fn completed(&mut self, proof: Infallible, _: &mut Self::Call, _: &mut service::Response<'_>) {
        match proof {}
    }
}

impl<'r, 'd, 'a, O> Business<'r, 'd, O> for Wake<'a> {
    type Call = Producer<BidiDeferred<'a>>;
    type Timer = timers::On;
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
        start.finish(Producer::new(
            BidiDeferred {
                ingress: self.0.ingress,
                output: Deferred {
                    stage: 0,
                    dropped: self.0.dropped,
                    polls: self.0.polls,
                    error: self.0.error,
                },
            },
            metadata::Metadata::new(), Status::ok(),
        ), None, handler::Production::Ready);
    }

    fn request(
        &mut self, _: &mut app::Turn<'_, '_, 'd, O>, _: active::Entry<'r>,
        _: &mut Self::Call, _: service::Request<'_, 'd>, reply: &mut service::Response<'_>,
    ) -> handler::Production {
        reply.finish_with(Status::from_code(Code::Internal));
        handler::Production::Idle
    }

    fn frame(
        &mut self, call: &mut Self::Call, frame: message::Frame<'d>,
        reply: &mut service::Response<'_>,
    ) {
        match Bytes.decode(&frame) {
            Ok(message) => call.source.message(message),
            Err(status) => reply.finish_with(status),
        }
    }

    fn trailers(
        &mut self, call: &mut Self::Call, trailers: metadata::Decoded,
        _: &mut service::Response<'_>,
    ) {
        call.source.trailers(trailers);
    }

    fn produce(
        &mut self, call: &mut Self::Call,
        timer: &mut timers::Output<'_, 'r, 'd, Self::Timer>,
        reply: &mut service::Response<'_>,
    ) -> handler::OutputState {
        call.turn(&mut Bytes, timer, reply)
    }

    fn completed(&mut self, proof: Infallible, _: &mut Self::Call, _: &mut service::Response<'_>) {
        match proof {}
    }
}
