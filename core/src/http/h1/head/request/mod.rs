//! Request-head semantics bound to the scanned input.

pub mod offers;
mod parts;
mod plan;
pub mod pool;
pub mod scan;
mod seal;
mod sealed;
pub mod trace;

pub use parts::Parts;
pub use plan::Plan;
pub(super) use seal::Seal;
pub use sealed::route::Route;

use crate::http::{
    field::head::Name,
    h1::{
        field::{self, Connection, Transfer, expect},
        framing::{self, Admission},
        head::{self, Semantic, line},
        switch, target,
    },
    payload::response::Method,
};
use crate::request::{self, span};

#[derive(Clone, Copy, Default)]
pub struct Fields {
    pub message: Message,
    pub routing: Routing,
}

pub struct Admitted<L = request::Layout> {
    pub framing: Admission<(), ()>,
    pub layout: L,
    pub connection: Connection,
    pub coding: Coding,
}

pub trait Projection: Copy + Seal {
    fn project(
        line: &impl line::Data,
        target: target::Target,
        peer: Option<span::Span>,
    ) -> Option<Self>;
}

fn layout(line: &impl line::Data, target: target::Target, peer: span::Span) -> request::Layout {
    let (form, peer, route) = target.projection(peer);
    request::Layout::new(line.packed(form), peer, route)
}

impl Projection for request::Layout {
    fn project(
        line: &impl line::Data,
        target: target::Target,
        peer: Option<span::Span>,
    ) -> Option<Self> {
        Some(layout(line, target, peer?))
    }
}

impl Projection for () {
    fn project(_: &impl line::Data, _: target::Target, peer: Option<span::Span>) -> Option<Self> {
        peer?;
        Some(())
    }
}

fn authority<E, A>(
    host: target::Request,
    target: target::Target,
    version: line::Version,
) -> Result<Option<span::Span>, head::Error<E, A>> {
    let error =
        |cause| head::Error::Target(Semantic::Admission(framing::RequestError::Authority(cause)));
    host.lookup(target, version)
        .ok_or_else(|| error(target::Error::MissingHost))?
        .location()
        .ok_or_else(|| error(target::Error::EmptyAuthority))
}

impl<L: Projection> Admitted<L> {
    pub(in crate::http::h1) fn from_host<E, A>(
        line: &impl line::Data,
        host: target::Request,
    ) -> Result<Self, head::Error<E, A>> {
        let target = line.plan();
        let peer = authority(host, target, line.version())?;
        let layout = L::project(line, target, peer)
            .ok_or(head::Error::Layout(target::Error::InvalidHost))?;
        Ok(Self {
            layout,
            framing: Admission::new((), (), framing::RequestBody::Empty, expect::Decision::None),
            connection: Connection::default(),
            coding: Coding::Plain,
        })
    }
}

impl Fields {
    pub(in crate::http::h1) fn with_host(host: target::Request) -> Self {
        Self {
            routing: Routing {
                host,
                ..Routing::default()
            },
            message: Message::default(),
        }
    }

    pub fn apply(
        mut self,
        field: &field::Entry<'_>,
        version: line::Version,
    ) -> Result<Self, Semantic> {
        let value = field.value();
        match field.kind() {
            Name::ContentLength => {
                self.message.framing = self
                    .message
                    .framing
                    .try_length(value)
                    .map_err(Semantic::Field)?;
            }
            Name::TransferEncoding => {
                self.message = self.message.try_coding(value).map_err(Semantic::Field)?;
            }
            Name::Host => {
                self.routing
                    .host
                    .record_value(value, Some(field.value_span()))
                    .map_err(Semantic::Host)?;
            }
            Name::Expect => {
                self.message = self.message.with_expect(value);
            }
            Name::Connection => {
                self.routing.connection = self
                    .routing
                    .connection
                    .try_push(value)
                    .map_err(Semantic::Connection)?;
            }
            Name::Upgrade => {
                self.routing = self
                    .routing
                    .try_upgrade(value, version)
                    .map_err(Semantic::Upgrade)?;
            }
            Name::Invalid
            | Name::Method
            | Name::Scheme
            | Name::Path
            | Name::Status
            | Name::Authority
            | Name::Protocol
            | Name::AcceptEncoding
            | Name::Te
            | Name::KeepAlive
            | Name::ProxyConnection
            | Name::Regular => {}
        }
        Ok(self)
    }

    pub fn admit_target(
        self,
        target: target::Target,
        version: line::Version,
        policy: target::Policy,
    ) -> Result<Admission, Semantic> {
        let source = self
            .routing
            .host
            .select(target, version, policy)
            .map_err(|cause| Semantic::Admission(framing::RequestError::Authority(cause)))?;
        self.message.retained(target, source.source(), version)
    }

    pub fn transition(
        self,
        method: Method,
        version: line::Version,
    ) -> Result<switch::Intent, Semantic> {
        switch::Intent::from_request(
            method,
            self.routing.connection,
            self.routing.upgrades,
            version,
        )
        .map_err(Semantic::Transition)
    }

    pub fn admit_parts(
        self,
        parts: &impl line::Data,
    ) -> Result<(Admission, request::Layout, span::Span), Semantic> {
        let target = parts.plan();
        let version = parts.version();
        let source = self
            .routing
            .host
            .select(target, version, target::Policy::Require)
            .map_err(|cause| Semantic::Admission(framing::RequestError::Authority(cause)))?;
        let message = self.message.retained(target, source.source(), version)?;
        let auth = source.span().map_err(Semantic::Authority)?;
        let layout = layout(parts, target, auth);
        Ok((message, layout, auth))
    }

    pub fn try_admit<E, A, L: Projection>(
        &self,
        parts: &impl line::Data,
        method: Method,
    ) -> Result<Admitted<L>, head::Error<E, A>> {
        let version = parts.version();
        let reject = |cause| head::Error::Target(Semantic::Admission(cause));
        let target = parts.plan();
        let auth = authority(self.routing.host, target, version)?;
        let (body, other) = self
            .message
            .framing
            .request(version)
            .map_err(|cause| reject(framing::RequestError::Framing(cause)))?;
        let expect = self
            .message
            .expectation
            .for_version(version, body)
            .map_err(|cause| reject(framing::RequestError::Expectation(cause)))?;
        self.transition(method, version)
            .map_err(head::Error::Method)?;
        let layout = L::project(parts, target, auth)
            .ok_or(head::Error::Layout(target::Error::InvalidHost))?;
        if other {
            return Err(head::Error::UnsupportedTransferEncoding);
        }
        Ok(Admitted {
            framing: Admission::new((), (), body, expect),
            layout,
            connection: self.routing.connection,
            coding: self.message.coding(),
        })
    }

    pub(super) const fn connection(self) -> Connection {
        self.routing.connection
    }

    pub(super) const fn upgrades(self) -> switch::Offers {
        self.routing.upgrades
    }
}

const _: () = assert!(core::mem::size_of::<Fields>() <= 6 * core::mem::size_of::<usize>());

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum Coding {
    #[default]
    Plain,
    Gzip,
    GzipOnly,
    Refused,
}

impl Coding {
    pub const fn allows_plain(self) -> bool {
        matches!(self, Self::Plain | Self::Gzip)
    }

    pub const fn allows_gzip(self) -> bool {
        matches!(self, Self::Gzip | Self::GzipOnly)
    }

    pub(in crate::http) const fn from_flags(identity: bool, gzip: bool) -> Self {
        match (identity, gzip) {
            (true, false) => Self::Plain,
            (true, true) => Self::Gzip,
            (false, true) => Self::GzipOnly,
            (false, false) => Self::Refused,
        }
    }
}

const _: () = assert!(core::mem::size_of::<Coding>() == core::mem::size_of::<bool>());

#[derive(Clone, Copy, Default)]
pub struct Message {
    framing: framing::Fields,
    expectation: expect::State,
    coding: Coding,
}

impl Message {
    fn retained(
        self,
        target: target::Target,
        source: target::Source,
        version: line::Version,
    ) -> Result<Admission, Semantic> {
        Admission::from_fields(self.framing, self.expectation, target, source, version)
            .map_err(Semantic::Admission)
    }

    pub fn try_length(mut self, length: usize) -> Result<Self, field::Error> {
        self.framing = self.framing.try_set(length)?;
        Ok(self)
    }

    pub fn try_coding(mut self, value: &[u8]) -> Result<Self, field::Error> {
        self.framing = self.framing.try_coding(value)?;
        Ok(self)
    }

    pub fn try_append(mut self, value: Transfer) -> Result<Self, field::Error> {
        self.framing = self.framing.try_append(value)?;
        Ok(self)
    }

    pub fn with_expect(mut self, value: &[u8]) -> Self {
        self.expectation = self.expectation.push(value);
        self
    }

    pub(in crate::http) fn set_coding(&mut self, coding: Coding) {
        self.coding = coding;
    }

    pub const fn coding(self) -> Coding {
        self.coding
    }
}

#[derive(Clone, Copy, Default)]
pub struct Routing {
    pub(in crate::http) host: target::Request,
    pub(in crate::http) connection: Connection,
    upgrades: switch::Offers,
}

impl Routing {
    pub(in crate::http::h1) fn record_host(
        &mut self,
        span: span::Span,
    ) -> Result<(), target::HostError> {
        self.host.record(span.is_empty(), Some(span))
    }

    pub const fn connection(self) -> Connection {
        self.connection
    }

    pub fn try_upgrade(
        mut self,
        value: &[u8],
        version: line::Version,
    ) -> Result<Self, switch::UpgradeError> {
        if version == line::Version::Ten {
            return Ok(self);
        }
        let next = self.upgrades.try_push(value)?;
        self.upgrades = next;
        Ok(self)
    }
}
