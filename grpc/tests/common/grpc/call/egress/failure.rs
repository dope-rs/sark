use std::convert::Infallible;
use sark_grpc::server::runtime::{
    run::{Business, Start},
    state::{Store, active, storage::raw::Lazy},
};
use sark_h2::server::app;
use std::{cell::Cell, task::Poll};

use sark_grpc::{
    Code, Codec, Status, encode, message,
    protocol::request,
    server::service::{
        self,
        handler,
        timers,
    },
};

pub struct Active<'a>(pub &'a Cell<u32>);

impl<'r, 'd, O> Business<'r, 'd, O> for Active<'_> {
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
        _: request::Head, mut start: Start<'_, 'r, '_, 'd, Self::Call>,
    ) {
        let reply = start.response();
        self.0.set(self.0.get() + 1);
        reply.push_message(b"sent".to_vec());
        start.finish((), None, handler::Production::Idle);
    }

    fn request(
        &mut self, _: &mut app::Turn<'_, '_, 'd, O>, _: active::Entry<'r>,
        _: &mut Self::Call, _: service::Request<'_, 'd>, output: &mut service::Response<'_>,
    ) -> handler::Production {
        output.finish_with(Status::ok());
        handler::Production::Idle
    }

    fn completed(&mut self, proof: Infallible, _: &mut Self::Call, _: &mut service::Response<'_>) {
        match proof {}
    }
}

pub struct Encoded<'a>(pub &'a Cell<[Option<Code>; 2]>);

impl Codec for Encoded<'_> {
    type Encode = ();
    type Decode<'a, 'input> = () where 'input: 'a;
    type Owned<'input> = ();

    fn encode<S: encode::Sink>(&mut self, _: &(), sink: S) -> Result<S::Output, Status> {
        let _ = sink.try_slices([b"bad".as_slice()])?;
        Err(Status::from_code(Code::DataLoss))
    }

    fn decode<'a, 'input: 'a>(
        &mut self,
        _: &'a message::Frame<'input>,
    ) -> Result<(), Status> {
        Ok(())
    }

    fn decode_frame<'input>(
        &mut self,
        _: message::Frame<'input>,
    ) -> Result<(), Status> {
        Ok(())
    }
}

impl<'r, 'd, O> Business<'r, 'd, O> for Encoded<'_> {
    type Call = Option<bool>;
    type Timer = timers::Off;
    type Storage = Lazy<Store<'r, 'd, Self::Call, Self::Timer>>;
    type Request = handler::Production;
    type Completion = Infallible;
    const BUFFERED: bool = false;
    const TASKS: bool = false;
    const COMPLETION: Option<Infallible> = None;

    fn start(
        &mut self, _: &mut app::Turn<'_, '_, 'd, O>,
        head: request::Head, start: Start<'_, 'r, '_, 'd, Self::Call>,
    ) {
        start.finish(Some(head.path() == b"/capacity/held"), None, handler::Production::Ready);
    }

    fn request(
        &mut self, _: &mut app::Turn<'_, '_, 'd, O>, _: active::Entry<'r>,
        _: &mut Self::Call, _: service::Request<'_, 'd>, response: &mut service::Response<'_>,
    ) -> handler::Production {
        response.finish_with(Status::ok());
        handler::Production::Idle
    }

    fn produce(
        &mut self, call: &mut Self::Call,
        _: &mut timers::Output<'_, 'r, 'd, Self::Timer>,
        reply: &mut service::Response<'_>,
    ) -> handler::OutputState {
        let Some(failed) = call.take() else {
            reply.finish_with(Status::ok());
            return handler::OutputState::Complete;
        };
        if !failed {
            reply.push_message(b"kept".to_vec());
        }
        match reply.try_encode(self, &()) {
            Ok(Poll::Ready(())) => handler::OutputState::Produced,
            Ok(Poll::Pending) => {
                *call = Some(failed);
                handler::OutputState::Blocked
            }
            Err(status) => {
                let mut codes = self.0.get();
                codes[usize::from(!failed)] = Some(status.code());
                self.0.set(codes);
                if failed {
                    reply.finish_with(status);
                    handler::OutputState::Complete
                } else {
                    handler::OutputState::Produced
                }
            }
        }
    }

    fn completed(&mut self, proof: Infallible, _: &mut Self::Call, _: &mut service::Response<'_>) {
        match proof {}
    }
}
