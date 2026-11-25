use core::{convert::Infallible, marker::PhantomData};
use o3::buffer::{resident, segments};
use sark_core::{
    body::{self, Policy, admit, receive::raw::Receive},
    decode::{self, request, state},
};
use crate::server::{payload, payload::Buffer, state::exchange::Data};

pub(crate) struct Accepted<'d>(PhantomData<&'d ()>);

impl<'d> state::Set for Accepted<'d> {
    type SyncOpen<P: Policy> = P::Receiving<'d, Data<'d>>;
    type SyncFinished<P: Policy> = P::Receiving<'d, Data<'d>>;
    type TaskOpen = Buffer<'d>;
    type TaskFinished = Buffer<'d>;
    type DuplexOpen = Option<segments::Chain<resident::Shared<'d>>>;
    type DuplexFinished = Option<segments::Chain<resident::Shared<'d>>>;
    type UnsupportedOpen = Buffer<'d>;
    type UnsupportedFinished = Buffer<'d>;
}

impl<'d> state::admit::Payload for Accepted<'d> {
    fn sync_open<P: Policy>(body: admit::Track<admit::Open>) -> Self::SyncOpen<P> { <P::Receiving<'d, Data<'d>> as Receive<'d, Data<'d>>>::new(body) }
    fn sync_done<P: Policy>(body: admit::Track<admit::Finished>) -> Self::SyncFinished<P> { <P::Receiving<'d, Data<'d>> as Receive<'d, Data<'d>>>::finished(body) }
}
impl state::admit::End for Accepted<'_> {
    fn sync<P: Policy>(body: Self::SyncOpen<P>) -> Self::SyncFinished<P> { body }
}
impl state::admit::Bodies for Accepted<'_> {}


pub(crate) type Routed<'d, R> =
    request::Guarded<<R as decode::Decode<'d>>::Guarded<Accepted<'d>>>;

pub(crate) trait Deferred<'d, R: decode::Decode<'d>>: Sized {
    fn try_finish(self) -> (Self, Result<(), payload::Error>);
    fn route_mut(&mut self) -> &mut Routed<'d, R>;
    fn into_route(self) -> Routed<'d, R>;
}

impl<'d, R: decode::Decode<'d>> Deferred<'d, R> for Infallible {
    fn try_finish(self) -> (Self, Result<(), payload::Error>) { match self {} }
    fn route_mut(&mut self) -> &mut Routed<'d, R> { match *self {} }
    fn into_route(self) -> Routed<'d, R> { match self {} }
}

impl<'d, R: decode::Decode<'d>> Deferred<'d, R> for Routed<'d, R> {
    fn try_finish(self) -> (Self, Result<(), payload::Error>) {
        let request = self.into_state();
        let (request, result) = match R::finish_guarded(request) {
            Ok(request) => (request, Ok(())),
            Err(request) => (request, Err(payload::Error::Body(body::Error::InputFinished))),
        };
        (request::Guarded::new(request), result)
    }

    fn route_mut(&mut self) -> &mut Routed<'d, R> { self }
    fn into_route(self) -> Routed<'d, R> { self }
}
