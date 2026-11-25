use core::convert::Infallible;
use o3::buffer::{resident, segments};
use sark_core::{body::{Policy, receive::raw::Receive}, decode::{request, state::{self, open}}};

use crate::{conn::event, server::{payload::Buffer, state::exchange::Accepted}};

pub(crate) type Data<'d> = event::DataPayload<resident::Shared<'d>>;
pub(crate) type Receiving<'d> = open::Receiving<'d, Data<'d>, Buffer<'d>>;
pub(crate) type Buffered<'d, P> = <<P as request::Prepared<'d>>::Family as state::Family<'d, P>>::State<Receiving<'d>>;

pub(crate) trait Input<'d>:
    state::Set<
        TaskOpen: Into<Buffer<'d>>,
        TaskFinished: Into<Buffer<'d>>,
        UnsupportedOpen: Into<Buffer<'d>>,
        UnsupportedFinished: Into<Buffer<'d>>,
        DuplexFinished = <Self as state::Set>::DuplexOpen,
    >
{
    fn sync_open<P: Policy>(body: Self::SyncOpen<P>) -> P::Receiving<'d, Data<'d>>;
    fn sync_done<P: Policy>(body: Self::SyncFinished<P>) -> P::Receiving<'d, Data<'d>>;
    fn duplex(body: Self::DuplexOpen) -> Option<segments::Chain<resident::Shared<'d>>>;
}

impl<'d> Input<'d> for state::Routed {
    fn sync_open<P: Policy>(body: Self::SyncOpen<P>) -> P::Receiving<'d, Data<'d>> {
        <P::Receiving<'d, Data<'d>> as Receive<'d, Data<'d>>>::new(body)
    }
    fn sync_done<P: Policy>(body: Self::SyncFinished<P>) -> P::Receiving<'d, Data<'d>> {
        <P::Receiving<'d, Data<'d>> as Receive<'d, Data<'d>>>::finished(body)
    }
    fn duplex((): ()) -> Option<segments::Chain<resident::Shared<'d>>> { None }
}

impl<'d> Input<'d> for Accepted<'d> {
    fn sync_open<P: Policy>(body: Self::SyncOpen<P>) -> P::Receiving<'d, Data<'d>> { body }
    fn sync_done<P: Policy>(body: Self::SyncFinished<P>) -> P::Receiving<'d, Data<'d>> { body }
    fn duplex(body: Self::DuplexOpen) -> Option<segments::Chain<resident::Shared<'d>>> { body }
}

impl<'d> Input<'d> for Receiving<'d> {
    fn sync_open<P: Policy>(body: Self::SyncOpen<P>) -> P::Receiving<'d, Data<'d>> { body }
    fn sync_done<P: Policy>(never: Infallible) -> P::Receiving<'d, Data<'d>> { match never {} }
    fn duplex(never: Infallible) -> Option<segments::Chain<resident::Shared<'d>>> { match never {} }
}
