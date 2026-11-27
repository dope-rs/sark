use std::convert::Infallible;
use sark_grpc::server::runtime::{
    run::{Business, Start},
    state::{Store, active, storage::raw::Lazy},
};
use sark_h2::server::app;

use std::cell::Cell;
use dope_test::alloc::Tracker;
use sark_grpc::{protocol::request, server::service::{self, handler, timers}};

pub struct Echo<'a>(pub &'a Cell<Option<usize>>);

impl<'r, 'd, O> Business<'r, 'd, O> for Echo<'_> {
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
        head: request::Head, mut start: Start<'_, 'r, '_, 'd, Self::Call>,
    ) {
        let reply = start.response();
        if head.path() == b"/test/prepare" {
            reply.push_message(b"discarded".to_vec());
            reply.trailers_mut().push(b"x-trailer", b"unfinished").expect("valid trailer");
        }
        start.finish((), Some(head), handler::Production::Idle);
    }

    fn request(
        &mut self, _: &mut app::Turn<'_, '_, 'd, O>, _: active::Entry<'r>,
        _: &mut (), request: service::Request<'_, 'd>, response: &mut service::Response<'_>,
    ) -> handler::Production {
        for (index, message) in request.messages.iter().enumerate() {
            let mut payload = Vec::with_capacity(message.len());
            for segment in message.payload.segments() {
                payload.extend_from_slice(segment);
            }
            let ((), used) = Tracker::measure(|| response.push_message(payload));
            if index != 0 {
                self.0.set(Some(used[0]));
            }
        }
        handler::Production::Idle
    }

    fn completed(&mut self, proof: Infallible, _: &mut Self::Call, _: &mut service::Response<'_>) {
        match proof {}
    }
}
