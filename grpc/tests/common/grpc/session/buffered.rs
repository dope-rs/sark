use std::convert::Infallible;
use sark_grpc::server::runtime::{
    run::{Business, Start},
    state::{Store, active, storage::raw::Lazy},
};
use sark_h2::server::app;

use sark_grpc::{message, protocol::request, server::service::{self, handler, timers}};

pub struct Join;

impl<'r, 'd, O> Business<'r, 'd, O> for Join {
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
        _: &mut (), request: service::Request<'_, 'd>, response: &mut service::Response<'_>,
    ) -> handler::Production {
        let mut payload = Vec::new();
        if request.head.path() == b"/input/one" {
            match request.messages.try_one() {
                Ok(message) => append(message, &mut payload),
                Err(status) => {
                    response.finish_with(status);
                    return handler::Production::Idle;
                }
            }
        } else {
            let mut messages = request.messages.into_iter();
            for message in messages.by_ref() {
                append(message, &mut payload);
            }
            assert_eq!(
                (messages.size_hint(), messages.next().is_none()),
                ((0, Some(0)), true)
            );
        }
        response.push_message(payload);
        handler::Production::Idle
    }

    fn completed(&mut self, proof: Infallible, _: &mut Self::Call, _: &mut service::Response<'_>) {
        match proof {}
    }
}

fn append(message: &message::Frame<'_>, payload: &mut Vec<u8>) {
    for segment in message.payload.segments() {
        payload.extend_from_slice(segment);
    }
}
