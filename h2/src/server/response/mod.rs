use std::{convert::Infallible, marker::PhantomData};

use o3::{
    buffer::{bytes::scope, hold, resident, storage},
    mem::slot,
};
use sark_core::{life, manifold::{stream::Boundary, task::response::{State, StreamSlot}}};
use sark_http::{
    field::{self, Response, metadata::section::rules},
    owner::handoff::{self, stage, Selection},
    payload::{
        fixed,
        owned,
        response::{Body, Content, dispatch, encoded, headers, status::Code},
    },
};

use crate::{conn::{self, event, machine}, stream};

mod head;
mod pending;
pub(in crate::server) mod raw;

pub(in crate::server) use head::{Count, Head, Staged};
pub use pending::Pending;
use raw::Inline;

pub(in crate::server) struct Encoder<
    'a, 'head, 'd, F: rules::Policy, E: event::Evidence, M: life::Mode<C, stream::Key>, I, S: StreamSlot = (), C: Copy = (),
> {
    connection: &'a mut machine::Connection<
        crate::ServerRole, F, resident::Shared<'d>, rules::RejectPush, E,
    >,
    stream: stream::Key,
    target: slot::Occupied<'head, Head<'d>>,
    input: I,
    storage: S,
    mode: PhantomData<(M, C)>,
}

pub(in crate::server) enum Done<
    'a, 'head, 'req, 'd: 'req, F: rules::Policy, E: event::Evidence, H,
    B: stage::Body<'req, 'd>, S,
> {
    Ready {
        staged: Staged<'a, 'd, F, E>,
        head: slot::Occupied<'head, Head<'d>>,
        source: S,
    },
    Body {
        staged: Staged<'a, 'd, F, E>,
        head: slot::Occupied<'head, Head<'d>>,
        source: S,
        selected: B::Deferred,
    },
    Head {
        staged: Staged<'a, 'd, F, E>,
        head: slot::Occupied<'head, Head<'d>>,
        source: S,
        selected: H,
        input: handoff::Slot<'req, 'd, (), B>,
    },
}

impl<'a, 'head, 'd, F: rules::Policy, E: event::Evidence, M: life::Mode<C, stream::Key>, I, S: StreamSlot, C: Copy>
    Encoder<'a, 'head, 'd, F, E, M, I, S, C>
{
    pub(in crate::server) fn new(
        connection: &'a mut machine::Connection<
            crate::ServerRole, F, resident::Shared<'d>, rules::RejectPush, E,
        >,
        stream: stream::Key,
        target: slot::Vacant<'head, Head<'d>>,
        state: State,
        count: Count,
        input: I,
        storage: S,
    ) -> Self {
        Self {
            connection,
            stream,
            target: raw::head(target, state, count),
            input,
            storage,
            mode: PhantomData,
        }
    }
}

impl<
    'a, 'head, 'req, 'd: 'req, F: rules::Policy, E: event::Evidence,
    M: life::Mode<C, stream::Key>, Q: scope::Source, B: stage::Body<'req, 'd>, S: StreamSlot, C: Copy,
> Encoder<'a, 'head, 'd, F, E, M, handoff::Slot<'req, 'd, Q, B>, S, C>
{
    fn content(&mut self, status: Code) -> Result<Content, (conn::Error, stream::Key)> {
        if status.is_info() {
            return Err((conn::Error::Informational(status), self.stream));
        }
        let method = self.connection.streams().headers().method(self.stream)
            .map_err(|error| (error, self.stream))?;
        Ok(Content::new(method, status.as_u16()))
    }

    fn omit(&mut self, status: Code) -> Result<bool, (conn::Error, stream::Key)> {
        Ok(matches!(self.content(status)?, Content::Forbidden | Content::Suppressed | Content::Empty))
    }

    fn empty<H: field::Source<headers::Application>>(
        self,
        status: Code,
        fields: H,
    ) -> Result<Done<'a, 'head, 'req, 'd, F, E, Q::Selection, B, S::Owner>, (conn::Error, stream::Key)> {
        self.prepare(Response::new(status, fields), fixed::Body::new(&[]), Boundary::End, None)
    }

    fn prepare<H: field::Source, V: Body<'d>>(
        self,
        fields: H,
        value: V,
        end: Boundary,
        source: Option<S::Stream>,
    ) -> Result<Done<'a, 'head, 'req, 'd, F, E, Q::Selection, B, S::Owner>, (conn::Error, stream::Key)> {
        let boundary = if value.is_empty() { end } else { Boundary::More };
        let Self { connection, stream, target, input, storage, .. } = self;
        connection.streams().headers().prepare(stream, fields, boundary)
            .map_err(|error| (error, stream))?;
        let staged = Staged { connection, stream };
        let mut head = target;
        if source.is_some() { head.get_mut().state = State::Streaming; }
        let selected: Selection<'d, Q::Selection, B> = Body::try_resolve(value, &input)
            .map_err(|error| (conn::Error::Response(error), stream))?
            .into();
        match selected {
            Selection::Empty => {}
            Selection::Owned(mut body) => {
                let body = storage::Shared::try_from(&mut body)
                    .map_err(storage::AllocError::Exhausted)
                    .map_err(owned::Error::Storage)
                    .map_err(conn::Error::Response)
                    .map_err(|error| (error, stream))?;
                head.get_mut().pending = Pending::single(body.into());
            }
            Selection::Copied(body) => {
                head.get_mut().copied = true;
                head.get_mut().pending = Pending::single(body.into());
            }
            Selection::Retained(body) => {
                if M::ENABLED {
                    head.get_mut().linked = input.linked_shared(&body);
                }
                head.get_mut().pending = Pending::single(body.into());
            }
            Selection::Segmented(body) => {
                if M::ENABLED {
                    head.get_mut().linked = input.linked_segments(&body)
                        .map_err(handoff::Error::Overflow)
                        .map_err(conn::Error::Handoff)
                        .map_err(|error| (error, stream))?;
                }
                head.get_mut().pending = Pending::new(body);
            }
            Selection::Linked(body) => {
                if M::ENABLED {
                    head.get_mut().linked = hold::Charge::from(&body);
                }
                head.get_mut().pending = Pending::new(body);
            }
            Selection::Fixed(body) => {
                head.get_mut().pending = Pending::single(resident::Shared::from(body.as_slice()));
            }
            Selection::Body(body) => {
                if M::ENABLED {
                    head.get_mut().linked = body.borrow().charge();
                }
                return Ok(Done::Body { staged, head, source: storage.insert(source), selected: body.defer() });
            }
            Selection::Head(selected) => {
                return Ok(Done::Head {
                    staged,
                    head,
                    selected,
                    source: storage.insert(source),
                    input: input.with_head(()),
                });
            }
        }
        Ok(Done::Ready { staged, head, source: storage.insert(source) })
    }

    fn inline<H: field::Source<headers::Application>>(
        self,
        status: Code,
        fields: H,
        value: Inline,
    ) -> Result<Done<'a, 'head, 'req, 'd, F, E, Q::Selection, B, S::Owner>, (conn::Error, stream::Key)> {
        let boundary = if value.len() == 0 { Boundary::End } else { Boundary::More };
        let Self { connection, stream, target, storage, .. } = self;
        connection.streams().headers().prepare(stream, Response::new(status, fields), boundary)
            .map_err(|error| (error, stream))?;
        let staged = Staged { connection, stream };
        let mut head = target;
        head.get_mut().pending = Pending::inline(value);
        Ok(Done::Ready { staged, head, source: storage.insert(None) })
    }
}

impl<
    'a, 'head, 'response, 'req, 'd: 'response + 'req, F: rules::Policy, E: event::Evidence,
    M: life::Mode<C, stream::Key>, Q: scope::Source, B: stage::Body<'req, 'd>, S: StreamSlot, C: Copy,
> dispatch::Transaction<'response, 'd> for Encoder<'a, 'head, 'd, F, E, M, handoff::Slot<'req, 'd, Q, B>, S, C>
{
    type Stream = S::Stream;
    type Done = Result<Done<'a, 'head, 'req, 'd, F, E, Q::Selection, B, S::Owner>, (conn::Error, stream::Key)>;

    fn fixed<H: field::Source<headers::Application>, V: Body<'d>>(
        mut self, status: Code, fields: H, body: V,
    ) -> Self::Done {
        if self.omit(status)? {
            return self.empty(status, fields);
        }
        self.prepare(Response::new(status, fields), body, Boundary::End, None)
    }

    fn statics<'body: 'd, H: field::Source<headers::Application>>(
        self, status: Code, fields: H, body: fixed::Body<'body>,
    ) -> Self::Done {
        self.fixed(status, fields, body)
    }

    fn sized_static<'body: 'd, H: field::Source<headers::Application>, const N: usize>(
        mut self, status: Code, fields: H, body: &'body [u8; N],
    ) -> Self::Done {
        let length = field::Entry::content_length::<N>();
        let (length, bytes): (_, &[u8]) = match self.content(status)? {
            Content::Allowed => (Some(length), body),
            Content::Suppressed => ((status != Code::RESET_CONTENT).then_some(length), &[]),
            Content::Forbidden | Content::Empty => (None, &[]),
            Content::Tunnel => (None, body),
        };
        self.prepare(
            (Response::new(status, fields), length),
            fixed::Body::new(bytes),
            Boundary::End,
            None,
        )
    }

    fn encoded<const EXACT: bool>(
        mut self,
        status: Code,
        fields: impl field::Source<headers::Application>,
        body: impl encoded::Source<EXACT>,
    ) -> Self::Done {
        if self.omit(status)? {
            return self.empty(status, fields);
        }
        let plan = body.try_plan()
            .map_err(|error| (conn::Error::Size(error.into()), self.stream))?;
        if plan.limit() <= Inline::CAPACITY {
            let body = Inline::try_encode(plan)
                .map_err(|error| (conn::Error::Build(error), self.stream))?;
            self.inline(status, fields, body)
        } else {
            let body = plan.into_shared()
                .map_err(|error| (conn::Error::Build(error), self.stream))?;
            self.prepare(Response::new(status, fields), body, Boundary::End, None)
        }
    }

    fn stream(
        mut self,
        status: Code,
        fields: impl field::Source<headers::Application>,
        source: Option<Self::Stream>,
    ) -> Self::Done {
        if self.omit(status)? || source.is_none() {
            return self.empty(status, fields);
        }
        self.prepare(
            Response::new(status, fields),
            fixed::Body::new(&[]),
            Boundary::More,
            source,
        )
    }
}

impl<'a, 'head, 'd, F: rules::Policy, E: event::Evidence, M: life::Mode<C, stream::Key>, C: Copy>
    sark_core::manifold::task::response::Destination<'d>
    for Encoder<'a, 'head, 'd, F, E, M, (), (), C>
{
    type Done = Result<
        (Staged<'a, 'd, F, E>, slot::Occupied<'head, Head<'d>>),
        (conn::Error, stream::Key),
    >;

    fn consume<'s, D, V, X>(
        self,
        id: sark_http::request::Id<'d>,
        value: Result<V, X>,
        source: slot::Vacant<'s, V::Stream>,
    ) -> (Self::Done, Option<slot::Occupied<'s, V::Stream>>)
    where
        V: dispatch::Response<'d, 'd, D>,
        X: Into<sark_core::route::Reject>,
    {
        use dispatch::Transaction as _;
        let Self { connection, stream, target, mode, .. } = self;
        let mut writer = Encoder {
            connection,
            stream,
            target,
            input: handoff::Slot::ready(Some(id)),
            storage: source,
            mode,
        };
        let done = match value {
            Ok(value) => <V as dispatch::Response<'d, 'd, D>>::consume(value, writer),
            Err(error) => {
                writer.target.get_mut().state =
                    State::Complete(sark_core::life::Outcome::Rejected);
                writer.fixed(
                    sark_core::route::Reject::status(error.into()),
                    (),
                    fixed::Body::new(&[]),
                )
            }
        };
        match done {
            Ok(Done::Ready { staged, head, source }) => (Ok((staged, head)), source),
            Ok(Done::Body { selected, .. }) | Ok(Done::Head { selected, .. }) => match selected {},
            Err(error) => (Err(error), None),
        }
    }
}

impl<'a, 'head, 'req, 'd: 'req, F: rules::Policy, E: event::Evidence, M: life::Mode<C, stream::Key>,
    B: stage::Body<'req, 'd>, C: Copy>
    Encoder<'a, 'head, 'd, F, E, M, handoff::Slot<'req, 'd, (), B>, (), C>
{
    fn request<R, A>(
        self,
        head: <<R::Request as sark_core::route::Schema>::Head as
            sark_core::request::raw::Projection<R::Request>>::Data<
                sark_http::field::metadata::section::storage::Bytes>,
        body: <<R::Request as sark_core::route::Schema>::Body as
            sark_core::body::Policy>::Ready<'req, 'd>,
        app: &A,
    ) -> Result<Done<'a, 'head, 'req, 'd, F, E, Infallible, B, ()>,
        (dope::core::BranchError<conn::Error, crate::frame::numbers::ErrorCode>, stream::Key)>
    where
        R: sark_core::manifold::Route<A, Kind = dispatch::Sync, Stream<'d> = dispatch::Never>,
    {
        use sark_core::{request::raw::Projection, route::{Project, Schema}};
        use sark_http::field::metadata::section::storage::{Bytes, Scope};
        use dope::core::BranchError;
        let failed = self.stream;
        scope::Owner::with((), |identity| {
            let head = <<R::Request as Schema>::Head as Projection<R::Request>>::bind::<Bytes>(head, identity);
            let projected = <<R::Request as Schema>::Head as Projection<R::Request>>::borrow::<<Bytes as Scope>::Scoped<'_>>(&head);
            let source = <<R::Request as Schema>::Head as Projection<R::Request>>::source::<Bytes>(&head);
            let Self { connection, stream, target, input, mode, .. } = self;
            let writer = Encoder {
                connection, stream, target, input: input.with_head(source),
                storage: (), mode,
            };
            let error = 'project: {
                let request = match R::Request::try_view(&projected, body) {
                    Ok(request) => request,
                    Err(error) => {
                        drop(writer);
                        break 'project error;
                    }
                };
                let done = <_ as dispatch::Response<'_, 'd, R>>::consume(
                    R::invoke(request, app), writer,
                );
                drop(projected);
                return match done.map_err(|(error, stream)| (BranchError::First(error), stream))? {
                    Done::Ready { staged, head: target, source } => {
                        drop(head);
                        Ok(Done::Ready { staged, head: target, source })
                    }
                    Done::Body { staged, head: target, source, selected } => {
                        drop(head);
                        Ok(Done::Body { staged, head: target, source, selected })
                    }
                    Done::Head { staged, head: mut target, source, selected, input } => {
                        let body = <<R::Request as Schema>::Head as Projection<R::Request>>::resolve::<Bytes>(head, selected);
                        if M::ENABLED {
                            target.get_mut().linked = input.linked_shared(&body);
                        }
                        target.get_mut().pending = Pending::single(body.into());
                        drop(input);
                        Ok(Done::Ready { staged, head: target, source })
                    }
                };
            };
            drop(projected);
            drop(head);
            drop(error);
            Err((BranchError::Second(crate::frame::numbers::ErrorCode::InternalError), failed))
        })
    }
}

impl<'a, 'head, 'd, F: rules::Policy, E: event::Evidence, M: life::Mode<C, stream::Key>, C: Copy>
    sark_core::decode::dispatch::Destination<'d> for Encoder<'a, 'head, 'd, F, E, M, (), (), C>
{
    type Output = (Staged<'a, 'd, F, E>, slot::Occupied<'head, Head<'d>>);
    type Failure = (dope::core::BranchError<conn::Error, crate::frame::numbers::ErrorCode>, stream::Key);

    fn dispatch<R, A>(
        self,
        head: <<R::Request as sark_core::route::Schema>::Head as
            sark_core::request::raw::Projection<R::Request>>::Data<
                sark_http::field::metadata::section::storage::Bytes>,
        body: <<R::Request as sark_core::route::Schema>::Body as
            sark_core::body::Policy>::Received<'d>,
        app: &A,
    ) -> Result<Self::Output, Self::Failure>
    where
        R: sark_core::manifold::Route<A, Kind = dispatch::Sync, Stream<'d> = dispatch::Never>,
    {
        use dope::core::BranchError;
        use sark_core::{body::Policy, route::Schema};
        let failed = self.stream;
        let body = match <R::Request as Schema>::Body::received(body) {
            Ok(body) => body,
            Err(rejected) => {
                drop(head);
                drop(rejected);
                return Err((BranchError::Second(crate::frame::numbers::ErrorCode::InternalError), failed));
            }
        };
        let Self { connection, stream, target, mode, .. } = self;
        match body {
            std::ops::ControlFlow::Continue(body) => {
                let writer = Encoder {
                    connection, stream, target, mode, storage: (),
                    input: handoff::Slot::ready(None),
                };
                let ready = <R::Request as Schema>::Body::borrowed::
                    <<<R::Request as Schema>::Body as Policy>::Stored<'d>>(&body);
                match writer.request::<R, A>(head, ready, app)? {
                    Done::Ready { staged, head, source: () } => Ok((staged, head)),
                    Done::Body { selected, .. } | Done::Head { selected, .. } => match selected {},
                }
            }
            std::ops::ControlFlow::Break(body) => {
                let input = handoff::Slot::new(
                    <R::Request as Schema>::Body::owned_body::
                        <<<R::Request as Schema>::Body as Policy>::Stored<'d>>(&body),
                );
                let writer = Encoder { connection, stream, target, mode, storage: (), input };
                let ready = <R::Request as Schema>::Body::owned::
                    <<<R::Request as Schema>::Body as Policy>::Stored<'d>>(&body);
                match writer.request::<R, A>(head, ready, app)? {
                    Done::Ready { staged, head, source: () } => Ok((staged, head)),
                    Done::Body { staged, mut head, source: (), selected: () } => {
                        let body = <R::Request as Schema>::Body::into_body::
                            <<<R::Request as Schema>::Body as Policy>::Stored<'d>>(body);
                        head.get_mut().pending = Pending::content(body)
                            .map_err(|error| (BranchError::First(conn::Error::Response(error)), stream))?;
                        Ok((staged, head))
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
    ) -> std::ops::ControlFlow<
        Result<Self::Output, Self::Failure>,
        sark_core::request::raw::Parsed<
            sark_core::request::Head<sark_http::field::metadata::section::storage::Bytes, Q::Frame>, Q>,
    >
    where
        Q: sark_core::route::Schema,
        G: sark_core::route::guard::Guard<A>,
    {
        use std::ops::ControlFlow;
        use dope::core::BranchError;
        use sark_core::{request::raw::{Projection, Wire}, route::guard};
        use sark_http::field::metadata::section::storage::Bytes;

        scope::Owner::with((), |identity| {
            let raw = <Wire as Projection<Q>>::bind::<Bytes>(raw, identity);
            let source = <Wire as Projection<Q>>::source::<Bytes>(&raw);
            let Self { connection, stream, target, mode, .. } = self;
            let writer = Encoder {
                connection, stream, target, mode, storage: (),
                input: handoff::Slot::ready(None).with_head(source),
            };
            let head = raw.owner().borrow();
            let check = guard::Head::from_parts(
                method, head.form(), Some(head.path()), head.authority(),
            );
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
                Ok(Done::Ready { staged, head, source: () }) => {
                    drop(raw);
                    Ok((staged, head))
                }
                Ok(Done::Body { selected, .. }) => match selected {},
                Ok(Done::Head { staged, mut head, selected, input, source: () }) => {
                    let body = <Wire as Projection<Q>>::resolve::<Bytes>(raw, selected);
                    if M::ENABLED {
                        head.get_mut().linked = input.linked_shared(&body);
                    }
                    head.get_mut().pending = Pending::single(body.into());
                    drop(input);
                    Ok((staged, head))
                }
                Err((error, failed)) => {
                    drop(raw);
                    Err((BranchError::First(error), failed))
                }
            })
        })
    }

}

impl<'a, 'head, 'd, F: rules::Policy, E: event::Evidence, M: life::Mode<C, stream::Key>, C: Copy>
    Encoder<'a, 'head, 'd, F, E, M, (), (), C>
{
    pub(in crate::server) fn status(
        self,
        status: Code,
        boundary: Boundary,
    ) -> Result<(Staged<'a, 'd, F, E>, slot::Occupied<'head, Head<'d>>), conn::Error> {
        let Self { connection, stream, target, .. } = self;
        connection.streams().headers().prepare(stream, Response::new(status, ()), boundary)?;
        Ok((Staged { connection, stream }, target))
    }
}
