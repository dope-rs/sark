use std::convert::Infallible;
use sark_grpc::server::runtime::{
    run::{Business, Start},
    state::{Store, active, storage::raw::Lazy},
};
use sark_h2::server::app;
use std::{cell::Cell, time::Duration};

use sark_core::manifold::stream::Boundary;
use sark_grpc::{
    Code, Status, message, metadata,
    protocol::request,
    server::service::{
        self,
        handler,
        timers,
    },
};
use sark_h2::{conn::event::Event, frame::numbers::ErrorCode, stream::Id};
use sark_http::field::{self, Entry, Lower, Value};

use crate::common::grpc::{
    session::fairness::Fairness,
    wire::{Failure, Peer},
};

#[derive(Default)]
pub struct Facts {
    pub starts: Cell<usize>,
    pub messages: Cell<usize>,
    pub outputs: Cell<usize>,
    pub drops: Cell<usize>,
    pub error: Cell<Option<timers::Error>>,
}

pub struct State<'a>(&'a Facts);

impl Drop for State<'_> {
    fn drop(&mut self) {
        self.0.drops.set(self.0.drops.get() + 1);
    }
}

pub struct Direct<'a>(pub &'a Facts);

impl<'a> Direct<'a> {
    fn begin<'r, 'd>(
        &mut self,
        head: request::Head,
        mut start: Start<'_, 'r, '_, 'd, State<'a>>,
        production: handler::Production,
    ) {
        self.0.starts.set(self.0.starts.get() + 1);
        if head.path() == b"/deadline/queued" {
            start.response().push_message(vec![7; 4]);
            start.response().finish_with(Status::ok());
        }
        start.finish(State(self.0), None, production);
    }
}

impl<'r, 'd, 'a, O> Business<'r, 'd, O> for Direct<'a> {
    type Call = State<'a>;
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
        self.begin(head, start, handler::Production::Idle);
    }

    fn frame(
        &mut self, _: &mut Self::Call, _: message::Frame<'d>,
        _: &mut service::Response<'_>,
    ) {
        self.0.messages.set(self.0.messages.get() + 1);
    }

    fn trailers(
        &mut self, _: &mut Self::Call, _: metadata::Decoded,
        reply: &mut service::Response<'_>,
    ) {
        reply.finish_with(Status::ok());
    }

    fn request(
        &mut self, _: &mut app::Turn<'_, '_, 'd, O>, _: active::Entry<'r>,
        _: &mut Self::Call, _: service::Request<'_, 'd>, response: &mut service::Response<'_>,
    ) -> handler::Production {
        response.finish_with(Status::from_code(Code::Internal));
        handler::Production::Idle
    }

    fn completed(&mut self, proof: Infallible, _: &mut Self::Call, _: &mut service::Response<'_>) {
        match proof {}
    }
}

pub struct Deferred<'a>(pub Direct<'a>);

impl<'r, 'd, 'a, O> Business<'r, 'd, O> for Deferred<'a> {
    type Call = State<'a>;
    type Timer = timers::On;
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
        self.0.begin(head, start, handler::Production::Ready);
    }

    fn request(
        &mut self, turn: &mut app::Turn<'_, '_, 'd, O>, entry: active::Entry<'r>,
        call: &mut Self::Call, request: service::Request<'_, 'd>,
        response: &mut service::Response<'_>,
    ) -> handler::Production {
        <Direct<'a> as Business<'r, 'd, O>>::request(
            &mut self.0, turn, entry, call, request, response,
        )
    }

    fn produce(
        &mut self, _: &mut Self::Call,
        output: &mut timers::Output<'_, 'r, 'd, Self::Timer>,
        _: &mut service::Response<'_>,
    ) -> handler::OutputState {
        let facts = self.0.0;
        facts.outputs.set(facts.outputs.get() + 1);
        if let Err(error) = output.defer_for(Duration::from_secs(1)) {
            facts.error.set(Some(error));
        }
        handler::OutputState::Pending
    }

    fn completed(&mut self, proof: Infallible, _: &mut Self::Call, _: &mut service::Response<'_>) {
        match proof {}
    }
}

pub fn try_fields<'a>(
    path: &'a [u8],
    timeout: Option<&'a [u8]>,
) -> Result<Vec<Entry<'a>>, field::Error> {
    let mut fields = Vec::from(Fairness::try_headers(path)?);
    if let Some(timeout) = timeout {
        fields.push(Entry::new(
            field::literal!(Lower::try_bytes(b"grpc-timeout")),
            Value::try_bytes(timeout)?,
        ));
    }
    Ok(fields)
}

#[derive(Default)]
pub struct Response {
    pub body: Vec<u8>,
    pub code: Option<Code>,
    pub reset: Option<ErrorCode>,
}

pub fn try_replies(peer: &mut Peer, ids: &[Id]) -> Result<Vec<Response>, Failure> {
    let mut replies: Vec<_> = ids.iter().map(|_| Response::default()).collect();
    while replies
        .iter()
        .any(|reply| reply.code.is_none() && reply.reset.is_none())
    {
        peer.try_flush()?;
        peer.try_read()?;
        while let Some(event) = peer.client.ingress().poll_event() {
            match event {
                Event::Data {
                    stream_id: stream,
                    data,
                    ..
                } => {
                    if let Some((_, reply)) = ids
                        .iter()
                        .zip(&mut replies)
                        .find(|(id, _)| **id == stream.id())
                    {
                        for bytes in data.segments() {
                            reply.body.extend_from_slice(bytes);
                        }
                    }
                }
                Event::Headers {
                    stream_id: stream,
                    head,
                    boundary: Boundary::End,
                    ..
                } => {
                    if let Some((_, reply)) = ids
                        .iter()
                        .zip(&mut replies)
                        .find(|(id, _)| **id == stream.id())
                    {
                        reply.code = Some(
                            Status::from_fields(head.fields())
                                .map_err(Failure::Response)?
                                .code(),
                        );
                    }
                }
                Event::StreamReset {
                    stream_id: stream,
                    error,
                    ..
                } => {
                    if let Some((_, reply)) = ids
                        .iter()
                        .zip(&mut replies)
                        .find(|(id, _)| **id == stream.id())
                    {
                        reply.reset = Some(error);
                    }
                }
                _ => {}
            }
        }
    }
    Ok(replies)
}
