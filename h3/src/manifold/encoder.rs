use std::{convert::Infallible, marker::PhantomData, mem::MaybeUninit, ops::ControlFlow};

use dope_quic::{stream::release, wire::stream::Id as StreamId};
use o3::{
    buffer::{bytes::scope, hold::{self, evidence::Off}, resident},
    mem::slot,
};
use sark_core::{
    body,
    life,
    manifold::{stream::Boundary, task::response::{self, StreamSlot}},
};
use sark_http::{
    field::{self, Response, metadata::section::rules},
    owner::{evidence, handoff::{self, stage, Selection}},
    payload::{
        fixed,
        response::{Body, Content, Method, dispatch, encoded, headers, status::Code},
    },
};

use crate::{
    conn::{self, io::replies, output::WritePayload},
    manifold::requests,
    stream,
};

mod raw;

#[repr(C)]
pub struct Initial<M: release::Mode, R> {
    reply: R,
    body_bytes: usize,
    linked: M::Projection,
    copied: bool,
    pub(in crate::manifold) state: response::State,
}

pub type Pending<'d, M = Off> = Initial<M, replies::Pending<'d>>;

pub trait Target<'d>: Sized {
    type Mode: release::Mode;
    type Output;

    fn bytes(&mut self, bytes: usize);
    fn linked(&mut self, charge: hold::Charge);
    fn copied(&mut self);
    fn state(&mut self, state: response::State);

    fn commit<P: rules::Policy>(
        self,
        prepared: replies::Prepared<'_, 'd, P>,
        body: Option<replies::Data<'d>>,
        boundary: Boundary,
    ) -> Result<Self::Output, conn::Error>;
}

impl<'d> Target<'d> for () {
    type Mode = Off;
    type Output = hold::Charge;

    fn bytes(&mut self, _: usize) {}
    fn linked(&mut self, _: hold::Charge) {}
    fn copied(&mut self) {}
    fn state(&mut self, _: response::State) {}

    fn commit<P: rules::Policy>(
        self,
        prepared: replies::Prepared<'_, 'd, P>,
        body: Option<replies::Data<'d>>,
        boundary: Boundary,
    ) -> Result<Self::Output, conn::Error> {
        prepared.commit(body, boundary)
    }
}

impl<'a, 'd, M: release::Mode> Target<'d>
    for slot::Occupied<'a, Initial<M, MaybeUninit<replies::Pending<'d>>>>
{
    type Mode = M;
    type Output = slot::Occupied<'a, Pending<'d, M>>;

    fn bytes(&mut self, bytes: usize) { self.get_mut().body_bytes = bytes; }
    fn linked(&mut self, charge: hold::Charge) { self.get_mut().linked = M::project(|| charge); }
    fn copied(&mut self) { self.get_mut().copied = true; }
    fn state(&mut self, state: response::State) { self.get_mut().state = state; }

    fn commit<P: rules::Policy>(
        self,
        prepared: replies::Prepared<'_, 'd, P>,
        body: Option<replies::Data<'d>>,
        boundary: Boundary,
    ) -> Result<Self::Output, conn::Error> {
        raw::commit(self, prepared, body, boundary)
    }
}

pub struct Encoder<
    'a, 'd, P: rules::Policy = rules::RetainRaw, T = (), I = (), S = (),
    O = life::mode::Disabled, C: Copy = (),
> {
    conn: &'a mut conn::Connection<'d, P>,
    target: stream::Target,
    method: Method,
    output: T,
    input: I,
    storage: S,
    mode: PhantomData<(O, C)>,
}

pub enum Done<
    'a, 'req, 'd: 'req, P: rules::Policy, T: Target<'d>,
    H, B: stage::Body<'req, 'd>, S,
> {
    Ready { output: T::Output, source: S },
    Body {
        prepared: replies::Prepared<'a, 'd, P>,
        target: T,
        source: S,
        selected: B::Deferred,
    },
    Head {
        prepared: replies::Prepared<'a, 'd, P>,
        target: T,
        source: S,
        selected: H,
        input: handoff::Slot<'req, 'd, (), B>,
    },
}

impl<'a, 'd, P: rules::Policy> Encoder<'a, 'd, P> {
    pub fn new(
        conn: &'a mut conn::Connection<'d, P>,
        target: stream::Target,
        method: Method,
    ) -> Self {
        Self { conn, target, method, output: (), input: (), storage: (), mode: PhantomData }
    }
}

impl<'a, 's, 'd, P: rules::Policy, M: release::Mode>
    Encoder<'a, 'd, P, slot::Occupied<'s, Initial<M, MaybeUninit<replies::Pending<'d>>>>>
{
    pub(in crate::manifold) fn resident<O, C: Copy>(
        conn: &'a mut conn::Connection<'d, P>,
        target: stream::Target,
        method: Method,
        output: slot::Vacant<'s, Pending<'d, M>>,
        state: response::State,
    ) -> Encoder<'a, 'd, P, slot::Occupied<'s, Initial<M, MaybeUninit<replies::Pending<'d>>>>, (), (), O, C>
    where
        O: life::Mode<C, StreamId, Retention = M>,
    {
        Encoder {
            conn, target, method,
            output: raw::begin(output, state),
            input: (), storage: (), mode: PhantomData,
        }
    }
}

impl<'a, 'd, P: rules::Policy, T, O, C: Copy> Encoder<'a, 'd, P, T, (), (), O, C> {
    pub fn ready(self, id: Option<sark_http::request::Id<'d>>)
        -> Encoder<'a, 'd, P, T, handoff::Slot<'d, 'd, (), Infallible>, (), O, C>
    {
        Encoder {
            conn: self.conn, target: self.target, method: self.method,
            output: self.output, input: handoff::Slot::ready(id), storage: (), mode: self.mode,
        }
    }
}

impl<
    'a, 'req, 'd: 'req, P: rules::Policy, T: Target<'d>,
    Q: scope::Source, B: stage::Body<'req, 'd>, S: StreamSlot, O, C: Copy,
> Encoder<'a, 'd, P, T, handoff::Slot<'req, 'd, Q, B>, S, O, C>
where
    O: life::Mode<C, StreamId, Retention = T::Mode>,
{
    fn content(&self, status: Code) -> Result<Content, conn::Error> {
        if status.is_info() { return Err(conn::Error::Informational(status)); }
        Ok(Content::new(self.method, status.as_u16()))
    }

    fn omit(&self, status: Code) -> Result<bool, conn::Error> {
        Ok(matches!(self.content(status)?, Content::Forbidden | Content::Suppressed | Content::Empty))
    }

    fn empty<H: field::Source<headers::Application>>(
        self,
        status: Code,
        fields: H,
    ) -> Result<Done<'a, 'req, 'd, P, T, Q::Selection, B, S::Owner>, conn::Error> {
        self.prepare(Response::new(status, fields), fixed::Body::new(&[]), Boundary::End, None)
    }

    fn prepare<H: field::Source, V: Body<'d>>(
        self,
        fields: H,
        body: V,
        boundary: Boundary,
        source: Option<S::Stream>,
    ) -> Result<Done<'a, 'req, 'd, P, T, Q::Selection, B, S::Owner>, conn::Error> {
        let bytes = body.len();
        let selected: Selection<'d, Q::Selection, B> =
            Body::try_resolve(body, &self.input).map_err(conn::Error::Response)?.into();
        let Self { conn, target, mut output, input, storage, .. } = self;
        let prepared = conn.reply().prepare(target, fields)?;
        output.bytes(bytes);
        if source.is_some() { output.state(response::State::Streaming); }
        let body = match selected {
            Selection::Empty => None,
            Selection::Owned(body) => Some(WritePayload::Owned(body)),
            Selection::Copied(body) => {
                output.copied();
                Some(WritePayload::Shared(body))
            }
            Selection::Retained(body) => {
                if O::ENABLED { output.linked(input.linked_shared(&body)); }
                Some(WritePayload::Shared(body))
            }
            Selection::Segmented(body) => {
                if O::ENABLED {
                    match input.linked_segments(&body) {
                        Ok(charge) => output.linked(charge),
                        Err(error) => {
                            drop(body);
                            prepared.discard();
                            return Err(conn::Error::Handoff(handoff::Error::Overflow(error)));
                        }
                    }
                }
                Some(WritePayload::from(body))
            }
            Selection::Linked(body) => {
                if O::ENABLED { output.linked(hold::Charge::from(&body)); }
                Some(WritePayload::from(body))
            }
            Selection::Fixed(body) => Some(WritePayload::Retained(resident::Shared::from(body.as_slice()))),
            Selection::Body(body) => {
                if O::ENABLED { output.linked(body.borrow().charge()); }
                return Ok(Done::Body {
                    prepared, target: output, selected: body.defer(), source: storage.insert(source),
                });
            }
            Selection::Head(selected) => {
                return Ok(Done::Head {
                    prepared, target: output, selected,
                    source: storage.insert(source), input: input.with_head(()),
                });
            }
        };
        let output = finish(output, prepared, body, boundary)?;
        Ok(Done::Ready { output, source: storage.insert(source) })
    }
}

fn finish<'d, P: rules::Policy, T: Target<'d>>(
    target: T,
    prepared: replies::Prepared<'_, 'd, P>,
    body: Option<WritePayload<'d>>,
    boundary: Boundary,
) -> Result<T::Output, conn::Error> {
    let body = match body {
        Some(body) => match replies::Data::try_new(body) {
            Ok(body) => Some(body),
            Err((error, _)) => {
                prepared.discard();
                return Err(conn::Error::Reply(error));
            }
        },
        None => None,
    };
    target.commit(prepared, body, boundary)
}

impl<
    'a, 'response, 'req, 'd: 'response + 'req, P: rules::Policy, T: Target<'d>,
    Q: scope::Source, B: stage::Body<'req, 'd>, S: StreamSlot, O, C: Copy,
> dispatch::Transaction<'response, 'd>
    for Encoder<'a, 'd, P, T, handoff::Slot<'req, 'd, Q, B>, S, O, C>
where
    O: life::Mode<C, StreamId, Retention = T::Mode>,
{
    type Stream = S::Stream;
    type Done = Result<Done<'a, 'req, 'd, P, T, Q::Selection, B, S::Owner>, conn::Error>;

    fn fixed<H: field::Source<headers::Application>, V: Body<'d>>(
        self, status: Code, fields: H, body: V,
    ) -> Self::Done {
        if self.omit(status)? { return self.empty(status, fields); }
        self.prepare(Response::new(status, fields), body, Boundary::End, None)
    }

    fn statics<'body: 'd, H: field::Source<headers::Application>>(
        self, status: Code, fields: H, body: fixed::Body<'body>,
    ) -> Self::Done {
        self.fixed(status, fields, body)
    }

    fn sized_static<'body: 'd, H: field::Source<headers::Application>, const N: usize>(
        self, status: Code, fields: H, body: &'body [u8; N],
    ) -> Self::Done {
        let length = field::Entry::content_length::<N>();
        let (length, bytes): (_, &[u8]) = match self.content(status)? {
            Content::Allowed => (Some(length), body),
            Content::Suppressed => ((status != Code::RESET_CONTENT).then_some(length), &[]),
            Content::Forbidden | Content::Empty => (None, &[]),
            Content::Tunnel => (None, body),
        };
        self.prepare((Response::new(status, fields), length), fixed::Body::new(bytes), Boundary::End, None)
    }

    fn encoded<const EXACT: bool>(
        self,
        status: Code,
        fields: impl field::Source<headers::Application>,
        body: impl encoded::Source<EXACT>,
    ) -> Self::Done {
        if self.omit(status)? { return self.empty(status, fields); }
        let plan = body.try_plan().map_err(|error| conn::Error::Size(error.into()))?;
        let body = plan.into_shared().map_err(conn::Error::Build)?;
        self.prepare(Response::new(status, fields), body, Boundary::End, None)
    }

    fn stream(
        self,
        status: Code,
        fields: impl field::Source<headers::Application>,
        source: Option<Self::Stream>,
    ) -> Self::Done {
        if self.omit(status)? || source.is_none() { return self.empty(status, fields); }
        self.prepare(Response::new(status, fields), fixed::Body::new(&[]), Boundary::More, source)
    }
}

impl<'a, 'd, P: rules::Policy, T: Target<'d>, O, C: Copy> response::Destination<'d>
    for Encoder<'a, 'd, P, T, (), (), O, C>
where
    O: life::Mode<C, StreamId, Retention = T::Mode>,
{
    type Done = Result<T::Output, conn::Error>;

    fn consume<'s, D, V, E>(
        self,
        id: sark_http::request::Id<'d>,
        value: Result<V, E>,
        source: slot::Vacant<'s, V::Stream>,
    ) -> (Self::Done, Option<slot::Occupied<'s, V::Stream>>)
    where
        V: dispatch::Response<'d, 'd, D>,
        E: Into<sark_core::route::Reject>,
    {
        use dispatch::Transaction as _;
        let Self { conn, target, method, mut output, .. } = self;
        let value = match value {
            Ok(value) => {
                let writer = Encoder {
                    conn, target, method, output,
                    input: handoff::Slot::ready(Some(id)), storage: source, mode: PhantomData::<(O, C)>,
                };
                <V as dispatch::Response<'d, 'd, D>>::consume(value, writer)
            }
            Err(error) => {
                output.state(response::State::Complete(life::Outcome::Rejected));
                Encoder {
                    conn, target, method, output,
                    input: handoff::Slot::ready(Some(id)), storage: source, mode: PhantomData::<(O, C)>,
                }.fixed(sark_core::route::Reject::status(error.into()), (), fixed::Body::new(&[]))
            }
        };
        match value {
            Ok(Done::Ready { output, source }) => (Ok(output), source),
            Ok(Done::Head { selected, .. }) | Ok(Done::Body { selected, .. }) => match selected {},
            Err(error) => (Err(error), None),
        }
    }
}

impl<'a, 'd, P: rules::Policy> Done<'a, 'd, 'd, P, (), Infallible, Infallible, ()> {
    pub fn finish(self) -> hold::Charge {
        match self {
            Self::Ready { output, .. } => output,
            Self::Head { selected, .. } | Self::Body { selected, .. } => match selected {},
        }
    }
}

impl<'a, 'req, 'd: 'req, P: rules::Policy, T: Target<'d>, B: stage::Body<'req, 'd>, O, C: Copy>
    Encoder<'a, 'd, P, T, handoff::Slot<'req, 'd, (), B>, (), O, C>
where
    O: life::Mode<C, StreamId, Retention = T::Mode>,
{
    fn request<R, A>(
        self,
        head: <<R::Request as sark_core::route::Schema>::Head as
            sark_core::request::raw::Projection<R::Request>>::Data<
                sark_http::field::metadata::section::storage::Bytes>,
        body: <<R::Request as sark_core::route::Schema>::Body as
            body::Policy>::Ready<'req, 'd>,
        app: &A,
    ) -> Result<Done<'a, 'req, 'd, P, T, Infallible, B, ()>, Result<crate::frame::ErrorCode, conn::Error>>
    where
        R: sark_core::manifold::Route<A, Kind = dispatch::Sync, Stream<'d> = dispatch::Never>,
    {
        use sark_core::{request::raw::Projection, route::{Project, Schema}};
        use sark_http::field::metadata::section::storage::{Bytes, Scope};

        scope::Owner::with((), |identity| {
            let head = <<R::Request as Schema>::Head as Projection<R::Request>>::bind::<Bytes>(head, identity);
            let projected = <<R::Request as Schema>::Head as Projection<R::Request>>::borrow::<<Bytes as Scope>::Scoped<'_>>(&head);
            let source = <<R::Request as Schema>::Head as Projection<R::Request>>::source::<Bytes>(&head);
            let Self { conn, target, method, output, input, .. } = self;
            let writer = Encoder {
                conn, target, method, output, input: input.with_head(source), storage: (), mode: PhantomData::<(O, C)>,
            };
            let request = match R::Request::try_view(&projected, body) {
                Ok(request) => request,
                Err(error) => {
                    drop(writer);
                    drop(error);
                    return Err(Ok(crate::frame::ErrorCode::Internal));
                }
            };
            let done = <_ as dispatch::Response<'_, 'd, R>>::consume(R::invoke(request, app), writer);
            drop(projected);
            match done.map_err(Err)? {
                Done::Ready { output, source } => {
                    drop(head);
                    Ok(Done::Ready { output, source })
                }
                Done::Body { prepared, target, source, selected } => {
                    drop(head);
                    Ok(Done::Body { prepared, target, source, selected })
                }
                Done::Head { prepared, mut target, source, selected, input } => {
                    let body = <<R::Request as Schema>::Head as Projection<R::Request>>::resolve::<Bytes>(head, selected);
                    if O::ENABLED { target.linked(input.linked_shared(&body)); }
                    drop(input);
                    let output = finish(target, prepared, Some(WritePayload::Shared(body)), Boundary::End)
                        .map_err(Err)?;
                    Ok(Done::Ready { output, source })
                }
            }
        })
    }
}

impl<'a, 'd, P: rules::Policy, T: Target<'d>, O, C: Copy> sark_core::decode::dispatch::Destination<'d>
    for Encoder<'a, 'd, P, T, (), (), O, C>
where
    O: life::Mode<C, StreamId, Retention = T::Mode>,
{
    type Output = T::Output;
    type Failure = Result<crate::frame::ErrorCode, conn::Error>;

    fn dispatch<R, A>(
        self,
        head: <<R::Request as sark_core::route::Schema>::Head as
            sark_core::request::raw::Projection<R::Request>>::Data<
                sark_http::field::metadata::section::storage::Bytes>,
        body: <<R::Request as sark_core::route::Schema>::Body as body::Policy>::Received<'d>,
        app: &A,
    ) -> Result<Self::Output, Self::Failure>
    where
        R: sark_core::manifold::Route<A, Kind = dispatch::Sync, Stream<'d> = dispatch::Never>,
    {
        use sark_core::{body::Policy, route::Schema};
        let body = match <R::Request as Schema>::Body::received(body) {
            Ok(body) => body,
            Err(rejected) => {
                drop(head);
                drop(rejected);
                return Err(Ok(crate::frame::ErrorCode::Internal));
            }
        };
        let Self { conn, target, method, output, .. } = self;
        match body {
            ControlFlow::Continue(body) => {
                let writer = Encoder {
                    conn, target, method, output, storage: (),
                    input: handoff::Slot::ready(None), mode: PhantomData::<(O, C)>,
                };
                let ready = <R::Request as Schema>::Body::borrowed::
                    <<<R::Request as Schema>::Body as Policy>::Stored<'d>>(&body);
                match writer.request::<R, A>(head, ready, app)? {
                    Done::Ready { output, source: () } => Ok(output),
                    Done::Body { selected, .. } | Done::Head { selected, .. } => match selected {},
                }
            }
            ControlFlow::Break(body) => {
                let input = handoff::Slot::new(
                    <R::Request as Schema>::Body::owned_body::
                        <<<R::Request as Schema>::Body as Policy>::Stored<'d>>(&body),
                );
                let writer = Encoder { conn, target, method, output, storage: (), input, mode: PhantomData::<(O, C)> };
                let ready = <R::Request as Schema>::Body::owned::
                    <<<R::Request as Schema>::Body as Policy>::Stored<'d>>(&body);
                match writer.request::<R, A>(head, ready, app)? {
                    Done::Ready { output, source: () } => Ok(output),
                    Done::Body { prepared, target, source: (), selected: () } => {
                        let body = <R::Request as Schema>::Body::into_body::
                            <<<R::Request as Schema>::Body as Policy>::Stored<'d>>(body);
                        finish(target, prepared, Some(content(body)), Boundary::End).map_err(Err)
                    }
                    Done::Head { selected, .. } => match selected {},
                }
            }
        }
    }

    fn admit<Q, G, A>(
        self,
        raw: sark_core::request::raw::Parsed<
            sark_core::request::Head<sark_http::field::metadata::section::storage::Bytes, Q::Frame>, Q>,
        method: &sark_http::method::Method,
        app: &A,
    ) -> ControlFlow<
        Result<Self::Output, Self::Failure>,
        sark_core::request::raw::Parsed<
            sark_core::request::Head<sark_http::field::metadata::section::storage::Bytes, Q::Frame>, Q>,
    >
    where
        Q: sark_core::route::Schema,
        G: sark_core::route::guard::Guard<A>,
    {
        use sark_core::{request::raw::{Projection, Wire}, route::guard};
        use sark_http::field::metadata::section::storage::Bytes;

        scope::Owner::with((), |identity| {
            let raw = <Wire as Projection<Q>>::bind::<Bytes>(raw, identity);
            let source = <Wire as Projection<Q>>::source::<Bytes>(&raw);
            let Self { conn, target, method: response_method, output, .. } = self;
            let writer = Encoder {
                conn, target, method: response_method, output, storage: (),
                input: handoff::Slot::ready(None).with_head(source), mode: PhantomData::<(O, C)>,
            };
            let head = raw.owner().borrow();
            let check = guard::Head::from_parts(method, head.form(), Some(head.path()), head.authority());
            let done = match G::check(check, app, writer) {
                ControlFlow::Continue(writer) => {
                    drop(writer);
                    drop(head);
                    return ControlFlow::Continue(<Wire as Projection<Q>>::unbind::<Bytes>(raw));
                }
                ControlFlow::Break(done) => done,
            };
            drop(head);
            ControlFlow::Break(match done {
                Ok(Done::Ready { output, source: () }) => {
                    drop(raw);
                    Ok(output)
                }
                Ok(Done::Body { selected, .. }) => match selected {},
                Ok(Done::Head { prepared, mut target, selected, input, source: () }) => {
                    let body = <Wire as Projection<Q>>::resolve::<Bytes>(raw, selected);
                    if O::ENABLED { target.linked(input.linked_shared(&body)); }
                    drop(input);
                    finish(target, prepared, Some(WritePayload::Shared(body)), Boundary::End).map_err(Err)
                }
                Err(error) => {
                    drop(raw);
                    Err(Err(error))
                }
            })
        })
    }
}

fn content<'d>(body: sark_core::manifold::Content<'d>) -> WritePayload<'d> {
    use o3::base::Either;
    use sark_core::manifold::Bytes;
    match body {
        Either::Left(Bytes::Owned(body)) => WritePayload::Owned(body),
        Either::Left(Bytes::Retained(body)) => WritePayload::Retained(body),
        Either::Left(Bytes::Frozen(body)) => WritePayload::Shared(body.into_shared()),
        Either::Left(Bytes::Fixed(body)) => WritePayload::Retained(resident::Shared::from(body.as_slice())),
        Either::Right(body) => WritePayload::from(o3::buffer::segments::Shape::from(body)),
    }
}
