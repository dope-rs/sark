use std::{convert::Infallible, marker::PhantomData, mem::MaybeUninit, ops::ControlFlow};

use dope_quic::{
    stream::{release, send::Buffer},
    wire::stream::Id as StreamId,
};
use o3::{
    buffer::{
        hold::{self, evidence::Off},
        resident, storage,
    },
    mem::slot,
};
use sark_core::{
    life,
    manifold::{
        stream::Boundary,
        task::response::{self, StreamSlot},
    },
};
use sark_http::{
    field::{self, Response, metadata::section::rules},
    owner::evidence,
    payload::{
        fixed,
        response::{
            Body, Content, Method, dispatch, encoded, headers,
            status::{self, Code},
        },
    },
};

use crate::{
    conn::{self, io::replies},
    manifold::requests,
    stream,
};

pub(in crate::manifold) mod raw;

pub struct Initial<M: release::Mode> {
    body_bytes: usize,
    linked: M::Projection,
    copied: bool,
    pub(in crate::manifold) state: response::State,
}

pub struct Pending<'d, M: release::Mode = Off> {
    initial: Initial<M>,
    reply: replies::Pending<'d>,
}

impl<M: release::Mode> Initial<M> {
    pub fn new(state: response::State) -> Self {
        Self {
            body_bytes: 0,
            linked: M::Projection::default(),
            copied: false,
            state,
        }
    }

    pub(in crate::manifold) fn install<'s, 'd>(
        self,
        reply: replies::Pending<'d>,
        target: slot::raw::Vacant<'s, Pending<'d, M>>,
    ) -> slot::Occupied<'s, Pending<'d, M>> {
        target.insert(Pending {
            initial: self,
            reply,
        })
    }
}

pub struct Encoder<
    'a,
    'out,
    'd,
    P: rules::Policy = rules::RetainRaw,
    A = (),
    O: life::Mode<C, StreamId, Retention: release::Mode> = life::mode::Disabled,
    C: Copy = (),
> {
    conn: &'a mut conn::Connection<
        'd,
        P,
        sark_http::field::metadata::section::rules::RejectPush,
        sark_http::field::metadata::block::Plan,
    >,
    target: stream::Target,
    method: Method,
    output: &'out mut Initial<O::Retention>,
    id: Option<sark_http::request::Id<'d>>,
    storage: A,
    mode: PhantomData<(O, C)>,
}

impl<'a, 'out, 'd, P: rules::Policy> Encoder<'a, 'out, 'd, P> {
    pub(in crate::manifold) fn deferred<O, C: Copy>(
        conn: &'a mut conn::Connection<
            'd,
            P,
            rules::RejectPush,
            sark_http::field::metadata::block::Plan,
        >,
        target: stream::Target,
        method: Method,
        output: &'out mut Initial<O::Retention>,
    ) -> Encoder<'a, 'out, 'd, P, (), O, C>
    where
        O: life::Mode<C, StreamId, Retention: release::Mode>,
    {
        Encoder {
            conn,
            target,
            method,
            output,
            id: None,
            storage: (),
            mode: PhantomData,
        }
    }
}

impl<'a, 'out, 'd, P: rules::Policy, A, O, C: Copy> Encoder<'a, 'out, 'd, P, A, O, C>
where
    O: life::Mode<C, StreamId, Retention: release::Mode>,
{
    fn content(&self, status: Code) -> Result<Content, conn::Error> {
        if status.is_info() {
            return Err(conn::Error::Informational(status));
        }
        Ok(Content::new(self.method, status.as_u16()))
    }

    fn omit(&self, status: Code) -> Result<bool, conn::Error> {
        Ok(matches!(
            self.content(status)?,
            Content::Forbidden | Content::Suppressed | Content::Empty
        ))
    }
}

impl<'a, 'out, 'd, P: rules::Policy, A, O, C: Copy> Encoder<'a, 'out, 'd, P, A, O, C>
where
    O: life::Mode<C, StreamId, Retention: release::Mode>,
{
    fn empty<S, H: field::Source<headers::Application>>(
        self,
        status: Code,
        fields: H,
    ) -> Result<(replies::Pending<'d>, <A as StreamSlot<S>>::Owner), conn::Error>
    where
        A: StreamSlot<S>,
    {
        let Self {
            conn,
            target,
            output,
            storage,
            ..
        } = self;
        let prepared = conn
            .reply()
            .prepare(target, Response::new(status, fields))?;
        output.body_bytes = 0;
        let reply = finish(prepared, None, Boundary::End)?;
        Ok((reply, <A as StreamSlot<S>>::insert(storage, None)))
    }

    fn prepare<S, H: field::Source, V: Body<'d, Infallible>>(
        self,
        fields: H,
        body: V,
        boundary: Boundary,
        source: Option<S>,
    ) -> Result<
        (
            ControlFlow<replies::Pending<'d>, (replies::Prepared<'a, 'd>, Buffer<'d>)>,
            <A as StreamSlot<S>>::Owner,
        ),
        conn::Error,
    >
    where
        A: StreamSlot<S>,
    {
        let bytes = body.len();
        let body = body.try_prepare().map_err(conn::Error::Response)?;
        let Self {
            conn,
            target,
            output,
            id,
            storage,
            ..
        } = self;
        let prepared = conn.reply().prepare(target, fields)?;
        output.body_bytes = bytes;
        if source.is_some() {
            output.state = response::State::Streaming;
        }
        let body = V::store::<false, S, Self>(body, output, id);
        if V::BORROWS_OWNER {
            if let Some(body) = body {
                return Ok((
                    ControlFlow::Continue((prepared, body)),
                    <A as StreamSlot<S>>::insert(storage, source),
                ));
            }
        }
        let output = finish(prepared, body, boundary)?;
        Ok((
            ControlFlow::Break(output),
            <A as StreamSlot<S>>::insert(storage, source),
        ))
    }
}

impl<'place, 'a, 'out, 'd, P: rules::Policy, A, O, C: Copy, S>
    sark_http::payload::response::Destination<'place, 'd, S, Infallible>
    for Encoder<'a, 'out, 'd, P, A, O, C>
where
    O: life::Mode<C, StreamId, Retention: release::Mode>,
    Initial<O::Retention>: 'place,
{
    type Place = &'place mut Initial<O::Retention>;
    type Stored = Option<Buffer<'d>>;

    fn empty(_: Self::Place) -> Self::Stored {
        None
    }

    fn owned(_: Self::Place, body: storage::NonEmpty<Vec<u8>>) -> Self::Stored {
        Some(Buffer::Owned(body.into_storage()))
    }

    fn allocated(output: Self::Place, body: storage::NonEmpty<storage::Owned>) -> Self::Stored {
        if O::ENABLED {
            output.linked = hold::Charge::default().into();
        }
        Some(Buffer::Allocated(body.into_storage()))
    }

    fn shared<const COPIED: bool>(
        output: Self::Place,
        body: storage::NonEmpty<storage::Shared>,
    ) -> Self::Stored {
        if COPIED {
            output.copied = true;
        } else if O::ENABLED {
            output.linked = hold::Charge::default().into();
        }
        Some(Buffer::from(o3::buffer::segments::raw::Data::<
            'd,
            (),
            Infallible,
        >::from(storage::NonEmpty::<
            storage::Shared<resident::State<'d>>,
        >::from(body))))
    }

    fn retained<const INPUT: bool>(
        output: Self::Place,
        body: o3::buffer::segments::raw::Data<'d, (), Infallible>,
    ) -> Self::Stored {
        if O::ENABLED {
            output.linked = if INPUT {
                body.charge().into()
            } else {
                hold::Charge::default().into()
            };
        }
        Some(Buffer::from(body))
    }

    fn fixed<const DEFERRED: bool>(
        _: Self::Place,
        body: storage::NonEmpty<&'d [u8]>,
    ) -> Self::Stored {
        Some(Buffer::from(o3::buffer::segments::raw::Data::<
            'd,
            (),
            Infallible,
        >::from(storage::NonEmpty::<
            storage::Shared<resident::State<'d>>,
        >::from(body))))
    }
}
fn finish<'d>(
    prepared: replies::Prepared<'_, 'd>,
    body: Option<Buffer<'d>>,
    boundary: Boundary,
) -> Result<replies::Pending<'d>, conn::Error> {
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
    prepared.defer(body, boundary)
}

impl<'a, 'out, 'response, 'd: 'response, P: rules::Policy, A: StreamSlot<S>, O, C: Copy, S, Kind>
    dispatch::Transaction<'response, 'd, S, Infallible, Kind> for Encoder<'a, 'out, 'd, P, A, O, C>
where
    O: life::Mode<C, StreamId, Retention: release::Mode>,
{
    type Done = Result<
        (
            ControlFlow<replies::Pending<'d>, (replies::Prepared<'a, 'd>, Buffer<'d>)>,
            <A as StreamSlot<S>>::Owner,
        ),
        conn::Error,
    >;

    fn fixed<
        Status: status::Source,
        H: field::Source<headers::Application>,
        V: Body<'d, Infallible>,
    >(
        self,
        status: Status::Value,
        fields: H,
        body: V,
    ) -> Self::Done {
        let status = Status::code(status);
        if self.omit(status)? {
            let (reply, source) = self.empty::<S, _>(status, fields)?;
            return Ok((ControlFlow::Break(reply), source));
        }
        self.prepare(
            Response::new(status, fields),
            body,
            Boundary::End,
            None::<S>,
        )
    }

    fn statics<'body: 'd, Status: status::Source, H: field::Source<headers::Application>>(
        self,
        status: Status::Value,
        fields: H,
        body: fixed::Body<'body>,
    ) -> Self::Done {
        let status = Status::code(status);
        if self.omit(status)? {
            let (reply, source) = self.empty::<S, _>(status, fields)?;
            return Ok((ControlFlow::Break(reply), source));
        }
        self.prepare(
            Response::new(status, fields),
            body,
            Boundary::End,
            None::<S>,
        )
    }

    fn sized_static<
        'body: 'd,
        Status: status::Source,
        H: field::Source<headers::Application>,
        const N: usize,
    >(
        self,
        status: Status::Value,
        fields: H,
        body: &'body [u8; N],
    ) -> Self::Done {
        let status = Status::code(status);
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
            None::<S>,
        )
    }

    fn encoded<const EXACT: bool, Status: status::Source>(
        self,
        status: Status::Value,
        fields: impl field::Source<headers::Application>,
        body: impl encoded::Source<EXACT>,
    ) -> Self::Done {
        let status = Status::code(status);
        if self.omit(status)? {
            let (reply, source) = self.empty::<S, _>(status, fields)?;
            return Ok((ControlFlow::Break(reply), source));
        }
        let limit = match body.try_limit() {
            Ok(limit) => limit,
            Err(error) => {
                drop(body);
                return Err(conn::Error::Size(error.into()));
            }
        };
        let payload = if EXACT {
            match encoded::build::<_, storage::Exact>(body, limit) {
                Ok(owner) => Buffer::Complete(owner),
                Err(error) => return Err(conn::Error::Build(error)),
            }
        } else {
            match encoded::build::<_, storage::Owned>(body, limit) {
                Ok(owner) => Buffer::Allocated(owner),
                Err(error) => return Err(conn::Error::Build(error)),
            }
        };
        let bytes = payload.len();
        let payload = if bytes == 0 {
            drop(payload);
            None
        } else {
            Some(payload)
        };
        let Self {
            conn,
            target,
            output,
            storage,
            ..
        } = self;
        let prepared = conn
            .reply()
            .prepare(target, Response::new(status, fields))?;
        output.body_bytes = bytes;
        if O::ENABLED && payload.is_some() {
            output.linked = hold::Charge::default().into();
        }
        let output = finish(prepared, payload, Boundary::End)?;
        Ok((
            ControlFlow::Break(output),
            <A as StreamSlot<S>>::insert(storage, None),
        ))
    }

    fn stream<Status: status::Source>(
        self,
        status: Status::Value,
        fields: impl field::Source<headers::Application>,
        source: Option<S>,
    ) -> Self::Done
    where
        S: dispatch::Source<Kind>,
    {
        let status = Status::code(status);
        let content = self.content(status)?;
        if matches!(
            content,
            Content::Forbidden | Content::Suppressed | Content::Empty
        ) {
            let (reply, source) = self.empty::<S, _>(status, fields)?;
            return Ok((ControlFlow::Break(reply), source));
        }
        let Some(source) = source else {
            let (reply, source) = self.empty::<S, _>(status, fields)?;
            return Ok((ControlFlow::Break(reply), source));
        };
        if <S as dispatch::Source<Kind>>::KNOWN && matches!(content, Content::Allowed) {
            let mut digits = [MaybeUninit::uninit(); 20];
            let length = field::Entry::content_length_in(
                <S as dispatch::Source<Kind>>::length(&source),
                &mut digits,
            );
            return self.prepare(
                (Response::new(status, fields), [length]),
                fixed::Body::new(&[]),
                Boundary::More,
                Some(source),
            );
        }
        self.prepare(
            Response::new(status, fields),
            fixed::Body::new(&[]),
            Boundary::More,
            Some(source),
        )
    }
}

impl<'a, 'out, 'd, P: rules::Policy, O, C: Copy> Encoder<'a, 'out, 'd, P, (), O, C>
where
    O: life::Mode<C, StreamId, Retention: release::Mode>,
{
    pub(in crate::manifold) fn status(
        self,
        status: Code,
    ) -> Result<replies::Pending<'d>, conn::Error> {
        self.content(status)?;
        let (reply, ()) = self.empty::<dispatch::Never, _>(status, ())?;
        Ok(reply)
    }

    pub fn consume<D, V, A>(
        self,
        id: sark_http::request::Id<'d>,
        value: V,
        source: A,
    ) -> Result<(replies::Pending<'d>, A::Owner), conn::Error>
    where
        V: dispatch::Response<'d, 'd, D, Infallible>,
        A: StreamSlot<V::Stream>,
    {
        let Self {
            conn,
            target,
            method,
            output,
            ..
        } = self;
        let (reply, source) = <V as dispatch::Response<'d, 'd, D, Infallible>>::consume(
            value,
            Encoder {
                conn,
                target,
                method,
                output,
                id: Some(id),
                storage: source,
                mode: PhantomData::<(O, C)>,
            },
        )?;
        let reply = match reply {
            ControlFlow::Break(reply) => reply,
            ControlFlow::Continue((prepared, body)) => finish(prepared, Some(body), Boundary::End)?,
        };
        Ok((reply, source))
    }

    pub fn dispatch<R, A, B, Storage>(
        self,
        head: <<R::Request as sark_core::route::Schema>::Head as
            sark_core::request::raw::Projection<R::Request>>::Data<
                sark_http::field::metadata::section::storage::Bytes>,
        body: B,
        app: &A,
        storage: Storage,
    ) -> Result<(replies::Pending<'d>, Storage::Owner), Result<crate::frame::ErrorCode, conn::Error>>
    where
        R: sark_core::manifold::Route<A> + sark_core::manifold::Invoke<'d, A, B, Infallible>,
        Storage: StreamSlot<R::Stream<'d>>,
    {
        use sark_core::{
            manifold::Invoke,
            request::raw::Projection,
            route::{Project, Schema},
        };
        use sark_http::field::metadata::section::storage::Bytes;
        let Self {
            conn,
            target,
            method,
            output,
            id,
            ..
        } = self;
        let writer = Encoder {
            conn,
            target,
            method,
            output,
            id,
            storage,
            mode: PhantomData::<(O, C)>,
        };
        let result = {
            let projected =
                <<R::Request as Schema>::Head as Projection<R::Request>>::borrow::<Bytes>(&head);
            let request = match <R::Request as Project<'d, B, Infallible>>::try_view::<&[u8]>(
                &projected, body,
            ) {
                Ok(request) => request,
                Err(error) => {
                    drop(writer);
                    drop(error);
                    return Err(Ok(crate::frame::ErrorCode::Internal));
                }
            };
            let result = <_ as dispatch::Response<'_, 'd, R, Infallible>>::consume(
                <R as Invoke<'d, A, B, Infallible>>::invoke::<&[u8]>(request, app),
                writer,
            );
            drop(projected);
            result
        };
        let (reply, stored) = result.map_err(Err)?;
        drop(head);
        let reply = match reply {
            ControlFlow::Break(reply) => reply,
            ControlFlow::Continue((prepared, body)) => {
                finish(prepared, Some(body), Boundary::End).map_err(Err)?
            }
        };
        Ok((reply, stored))
    }

    pub fn admit<Q, G, A>(
        self,
        raw: sark_core::request::raw::Parsed<
            sark_core::request::Head<sark_http::field::metadata::section::storage::Bytes, Q::Frame>,
            Q,
        >,
        method: &sark_http::method::Method,
        app: &A,
    ) -> ControlFlow<
        Result<replies::Pending<'d>, Result<crate::frame::ErrorCode, conn::Error>>,
        sark_core::request::raw::Parsed<
            sark_core::request::Head<sark_http::field::metadata::section::storage::Bytes, Q::Frame>,
            Q,
        >,
    >
    where
        Q: sark_core::route::Schema,
        G: sark_core::route::guard::Guard<A>,
    {
        use sark_core::route::guard;

        let result = 'guard: {
            {
                let head = raw.owner().borrow();
                let check = guard::Head::from_parts(
                    method,
                    head.form(),
                    Some(head.path()),
                    head.authority(),
                );
                match G::check::<Infallible>(check, app) {
                    ControlFlow::Continue(()) => drop(self),
                    ControlFlow::Break(reply) => {
                        break 'guard <_ as dispatch::Response<'_, 'd, (), Infallible>>::consume(
                            reply, self,
                        );
                    }
                };
            }
            return ControlFlow::Continue(raw);
        };
        drop(raw);
        ControlFlow::Break(match result {
            Ok((ControlFlow::Break(reply), ())) => Ok(reply),
            Ok((ControlFlow::Continue((prepared, body)), ())) => {
                finish(prepared, Some(body), Boundary::End).map_err(Err)
            }
            Err(error) => Err(Err(error)),
        })
    }
}
