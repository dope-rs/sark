use std::convert::Infallible;
use sark_grpc::server::runtime::{
    run::{Business, Start},
    state::{Store, active, storage::raw::Lazy},
};
use sark_h2::server::app;

use std::cell::Cell;
use sark_grpc::{Status, protocol::request, server::service::{self, handler, timers}};

pub struct Borrowed<'a>(pub &'a Cell<u32>);

impl<'r, 'd, O> Business<'r, 'd, O> for Borrowed<'_> {
    type Call = u32;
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
        start.finish(0, Some(head), handler::Production::Idle);
    }

    fn request(
        &mut self, _: &mut app::Turn<'_, '_, 'd, O>, _: active::Entry<'r>,
        call: &mut u32, _: service::Request<'_, 'd>, output: &mut service::Response<'_>,
    ) -> handler::Production {
        *call += 1;
        self.0.set(self.0.get() + 1);
        output.finish_with(Status::ok());
        handler::Production::Idle
    }

    fn completed(&mut self, proof: Infallible, _: &mut Self::Call, _: &mut service::Response<'_>) {
        match proof {}
    }
}
