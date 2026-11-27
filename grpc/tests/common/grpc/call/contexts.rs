use std::convert::Infallible;
use sark_grpc::server::runtime::{
    run::{Business, Start},
    state::{Store, active, storage::raw::Lazy},
};
use sark_h2::server::app;
use std::{cell::Cell, rc::Rc};

use dope_test::harness::{observe::VecCellExt as _, signals::Gate};
use sark_grpc::{
    Code, Codec, Status, encode, message, protocol::request,
    server::service::{self, handler::{self, modes::{Messages, Response}, unary}, timers},
};
use crate::common::codec::Bytes;

pub struct Owner {
    pub calls: usize,
    pub report: Rc<Cell<Option<usize>>>,
}

impl Drop for Owner {
    fn drop(&mut self) { self.report.set(Some(self.calls)); }
}

pub struct Echo(pub Owner);
pub struct NoMessage;
pub struct First(pub Owner);
pub struct FirstOnly<'a>(pub &'a Cell<Vec<(usize, Option<usize>)>>, pub Count);
pub struct All(pub Count);

pub struct Count {
    pub decoded: Gate,
}

impl Count {
    fn check(&self, decoded: Vec<u8>) -> Result<Vec<u8>, Status> {
        self.decoded.hit();
        if decoded == b"bad" {
            Err(Status::from_code(Code::InvalidArgument))
        } else {
            Ok(decoded)
        }
    }
}

impl Codec for Count {
    type Encode = Vec<u8>;
    type Decode<'a, 'input> = Vec<u8> where 'input: 'a;
    type Owned<'input> = Vec<u8>;

    fn encode<S: encode::Sink>(
        &mut self,
        item: &Self::Encode,
        sink: S,
    ) -> Result<S::Output, Status> {
        sink.try_slices([item.as_slice()])
    }

    fn decode<'a, 'input: 'a>(
        &mut self,
        input: &'a message::Frame<'input>,
    ) -> Result<Self::Decode<'a, 'input>, Status> {
        self.check(Bytes.decode(input)?)
    }

    fn decode_frame<'input>(
        &mut self,
        frame: message::Frame<'input>,
    ) -> Result<Self::Owned<'input>, Status> {
        self.check(Bytes.decode_frame(frame)?)
    }
}

impl<'r, 'd, O> Business<'r, 'd, O> for Echo {
    type Call = ();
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
        start.finish((), Some(head), handler::Production::Idle);
    }

    fn request(
        &mut self, _: &mut app::Turn<'_, '_, 'd, O>, _: active::Entry<'r>,
        _: &mut Self::Call, input: service::Request<'_, 'd>, reply: &mut service::Response<'_>,
    ) -> handler::Production {
        let mut codec = Bytes;
        let mut response = match unary::decode(&mut codec, input) {
            Ok(request) => {
                self.0.calls += 1;
                Response::new(request.body)
            }
            Err(status) => Response::empty(status),
        };
        response.apply(&mut codec, reply);
        handler::Production::Idle
    }

    fn completed(&mut self, proof: Infallible, _: &mut Self::Call, _: &mut service::Response<'_>) {
        match proof {}
    }
}

impl<'r, 'd, O> Business<'r, 'd, O> for NoMessage {
    type Call = ();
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
        start.finish((), Some(head), handler::Production::Idle);
    }

    fn request(
        &mut self, _: &mut app::Turn<'_, '_, 'd, O>, _: active::Entry<'r>,
        _: &mut Self::Call, input: service::Request<'_, 'd>, reply: &mut service::Response<'_>,
    ) -> handler::Production {
        let mut codec = Bytes;
        let mut response = match unary::decode(&mut codec, input) {
            Ok(_) => {
                let mut response = Response::<Vec<u8>>::empty(Status::ok());
                response.metadata.push(b"x-initial", b"kept").expect("initial metadata");
                response.trailers.push(b"x-trailing", b"kept").expect("trailing metadata");
                response
            }
            Err(status) => Response::empty(status),
        };
        response.apply(&mut codec, reply);
        handler::Production::Idle
    }

    fn completed(&mut self, proof: Infallible, _: &mut Self::Call, _: &mut service::Response<'_>) {
        match proof {}
    }
}

impl<'r, 'd, O> Business<'r, 'd, O> for First {
    type Call = ();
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
        start.finish((), Some(head), handler::Production::Idle);
    }

    fn request(
        &mut self, _: &mut app::Turn<'_, '_, 'd, O>, _: active::Entry<'r>,
        _: &mut Self::Call, input: service::Request<'_, 'd>, reply: &mut service::Response<'_>,
    ) -> handler::Production {
        let mut codec = Bytes;
        let mut messages = Messages::new(input.messages, &mut codec);
        self.0.calls += 1;
        let mut response = match messages.next() {
            Some(Ok(message)) => Response::new(message),
            Some(Err(status)) => Response::empty(status),
            None => Response::new(Vec::new()),
        };
        drop(messages);
        drop((input.head, input.trailers));
        response.apply(&mut codec, reply);
        handler::Production::Idle
    }

    fn completed(&mut self, proof: Infallible, _: &mut Self::Call, _: &mut service::Response<'_>) {
        match proof {}
    }
}

impl<'r, 'd, O> Business<'r, 'd, O> for FirstOnly<'_> {
    type Call = ();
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
        start.finish((), Some(head), handler::Production::Idle);
    }

    fn request(
        &mut self, _: &mut app::Turn<'_, '_, 'd, O>, _: active::Entry<'r>,
        _: &mut Self::Call, input: service::Request<'_, 'd>, reply: &mut service::Response<'_>,
    ) -> handler::Production {
        let mut messages = Messages::new(input.messages, &mut self.1);
        self.0.push(messages.size_hint());
        let mut response = match messages.next() {
            Some(Ok(message)) => Response::new(message),
            Some(Err(status)) => Response::empty(status),
            None => Response::empty(Status::from_code(Code::InvalidArgument)),
        };
        drop(messages);
        drop((input.head, input.trailers));
        response.apply(&mut self.1, reply);
        handler::Production::Idle
    }

    fn completed(&mut self, proof: Infallible, _: &mut Self::Call, _: &mut service::Response<'_>) {
        match proof {}
    }
}

impl<'r, 'd, O> Business<'r, 'd, O> for All {
    type Call = ();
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
        start.finish((), Some(head), handler::Production::Idle);
    }

    fn request(
        &mut self, _: &mut app::Turn<'_, '_, 'd, O>, _: active::Entry<'r>,
        _: &mut Self::Call, input: service::Request<'_, 'd>, reply: &mut service::Response<'_>,
    ) -> handler::Production {
        let mut messages = Messages::new(input.messages, &mut self.0);
        let mut last = Vec::new();
        let mut response = loop {
            match messages.next() {
                Some(Ok(message)) => last = message,
                Some(Err(status)) => {
                    drop(last);
                    break Response::empty(status);
                }
                None => break Response::new(last),
            }
        };
        drop(messages);
        drop((input.head, input.trailers));
        response.apply(&mut self.0, reply);
        handler::Production::Idle
    }

    fn completed(&mut self, proof: Infallible, _: &mut Self::Call, _: &mut service::Response<'_>) {
        match proof {}
    }
}
