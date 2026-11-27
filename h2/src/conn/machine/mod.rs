use core::marker;

use conn::{Message, config, event, ingress, outputs};
use dope::core::random;
use o3::buffer::storage;
use sark_core::{
    life::session,
    manifold::{
        client::event::Reset,
        schedule, server,
    },
};
use sark_http::{
    field::metadata::{
            block,
            section::{rules, state::Selected},
    },
    payload::compress::dynamic::hash,
};

use crate::{ClientRole, ServerRole, conn, frame::numbers, stream};

mod bound;
pub(crate) mod build;
mod decoder;
pub(crate) mod header;
pub mod ops;
pub(crate) use bound::Bound;
pub(in crate::conn) mod ready;
pub mod streams;
pub mod view;

use ops::state;
pub use ready::Ready;

pub struct Connection<'d, 
    R: crate::Role,
    F: rules::Policy = rules::RetainRaw,
    C: session::Storage + o3::buffer::raw::Convert<o3::buffer::resident::Shared<'d>> = storage::Shared,
    A: rules::Push = rules::RejectPush,
    E: event::Evidence = event::Retirement,
> {
    pub(super) ingress: ingress::Ingress<'d, F, C, E>,
    pub(in crate::conn) egress: outputs::Egress<'d>,
    pub(in crate::conn) state: state::State<R>,
    pub(super) push: marker::PhantomData<fn() -> A>,
}

impl<'d, R: crate::Role> Connection<'d, R> {
    pub fn try_new() -> Result<Self, config::Error> {
        Self::with_config(config::Config::default())
    }

    pub fn with_config(config: config::Config) -> Result<Self, config::Error> {
        Self::from_plan(config::Validated::new(config)?).map_err(config::Error::Build)
    }

    pub fn with_push<A: rules::Push>()
    -> Result<Connection<'d, R, rules::RetainRaw, storage::Shared, A>, config::Error> {
        Self::try_push(config::Config::default())
    }

    pub fn try_push<A: rules::Push>(
        config: config::Config,
    ) -> Result<Connection<'d, R, rules::RetainRaw, storage::Shared, A>, config::Error> {
        Connection::from_plan(config::Validated::new(config)?).map_err(config::Error::Build)
    }
}

impl<'d, R, F, C, A, E> Connection<'d, R, F, C, A, E>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage + o3::buffer::raw::Convert<o3::buffer::resident::Shared<'d>>,
    A: rules::Push,
    E: event::Evidence,
{
    pub fn from_plan(config: config::Validated<R>) -> Result<Self, conn::Build> {
        let seed = random::Seed::acquire().map_err(conn::Build::Entropy)?;
        Self::from_seed(config, hash::Seed::new(&seed))
    }
}

impl<'d, R, F, C, A, E> Connection<'d, R, F, C, A, E>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage + o3::buffer::raw::Convert<o3::buffer::resident::Shared<'d>>,
    A: rules::Push,
    E: event::Evidence,
{
    pub fn ingress(&mut self) -> ops::Ingress<'_, 'd, R, F, C, A, E> {
        ops::Ingress { conn: self }
    }

    pub fn control(&mut self) -> ops::Control<'_, 'd, R, F, C, A, E> {
        ops::Control { conn: self }
    }

    pub fn transfer(&mut self) -> ops::Transfer<'_, 'd, R, F, C, A, E> {
        ops::Transfer::new(self)
    }

    pub fn flow(&mut self) -> ops::Flow<'_, 'd, R, F, C, A, E> {
        ops::Flow { conn: self }
    }

    pub fn streams(&mut self) -> streams::Set<'_, 'd, R, F, C, A, E> {
        streams::Set { conn: self }
    }

    pub fn output(&self) -> view::Output<'_, 'd, R, F, C, A, E> {
        view::Output { conn: self }
    }

    pub fn settings(&self) -> view::Settings<'_, 'd, R, F, C, A, E> {
        view::Settings { conn: self }
    }

    pub fn status(&self) -> view::Status<'_, 'd, R, F, C, A, E> {
        view::Status { conn: self }
    }
}

impl<'d, F: rules::Policy, C: session::Storage + o3::buffer::raw::Convert<o3::buffer::resident::Shared<'d>>> Connection<'d, ClientRole, F, C> {
    pub fn cancel(&mut self, stream: stream::Key, reason: numbers::ErrorCode) {
        self.streams().cancel(stream, reason);
        self.ingress.events.cancel(stream);
    }
}

impl<'d, F, C, E> server::Connection<'d> for Connection<'d, ServerRole, F, C, rules::RejectPush, E>
where
    F: rules::Policy,
    C: session::Storage + o3::buffer::raw::Convert<o3::buffer::resident::Shared<'d>>,
    E: event::Evidence,
{
    type Owner = C;
    type Key = stream::Key;
    type Block = conn::DataBlock;
    type Message = Message;
    type Fields = F::Block;
    type Selection = Selected<F>;
    type Control = Option<block::Plan>;
    type Permit = event::Permit;
    type Data = event::DataPayload<'d>;
    type Retired = E::Retired;
    type Output = storage::Shared;
    type Error = conn::Error;
    type Writer<'a>
        = streams::Writer<'a, 'd, F, C, E>
    where
        Self: 'a;
    type Ready<'a>
        = Ready<'a, 'd, F, C, E>
    where
        Self: 'a;

    fn has_event(&mut self) -> bool {
        self.ingress().has_event()
    }

    fn ready(&mut self) -> Option<Self::Ready<'_>> {
        ready::Incoming::new(self).map(Ready::new)
    }

    fn poll_wake(&mut self) -> Option<schedule::Wake<Self::Key>> {
        self.flow().poll_wake()
    }

    fn writer(&mut self, stream: Self::Key) -> Self::Writer<'_> {
        streams::Writer::new(self, stream)
    }

    fn reset(&mut self, stream: Self::Key, reason: Reset) {
        self.streams()
            .cancel(stream, numbers::ErrorCode::from_reason(reason))
    }

    fn fail(&mut self) {
        self.control().goaway(numbers::ErrorCode::InternalError)
    }
}
