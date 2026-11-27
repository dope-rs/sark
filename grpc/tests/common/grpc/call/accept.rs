use std::convert::Infallible;
use sark_grpc::server::runtime::{
    run::{Business, Start},
    state::{Store, active, storage::raw::Lazy},
};
use sark_h2::server::app;

use sark_grpc::{Status, protocol::request, server::service::{self, handler, timers}};
use sark_h2::stream::Id;

pub struct Accept<'a>(pub &'a mut Vec<Id>);

impl<'r, 'd, O> Business<'r, 'd, O> for Accept<'_> {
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
        self.0.push(request.stream_id);
        response.finish_with(Status::ok());
        handler::Production::Idle
    }

    fn completed(&mut self, proof: Infallible, _: &mut Self::Call, _: &mut service::Response<'_>) {
        match proof {}
    }
}
