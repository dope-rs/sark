pub mod pending;

use pending::Initial;

use crate::{
    conn::{
        self,
        io::{
            sealed,
            replies::{self, Frame, Pending},
        },
    },
    frame::ErrorCode,
    manifold::{Dispatched, Staged},
    stream::Target,
};
use dope_quic::stream::{
    release,
    send::{Buffer, Limit},
};
use o3::{
    buffer::{
        storage::{self, inline},
        write::{self, consume},
    },
    mem::slot,
};
use sark_core::{
    manifold::{
        self, Invoke,
        stream::Boundary,
        task::response::{self, StreamSlot},
    },
    request,
    route::{Project, Schema, guard},
};
use sark_http::{
    field::{
        self, Response, date,
        head::Length,
        metadata::{
            block::Plan,
            section::{rules, storage::Bytes},
        },
    },
    method,
    payload::{
        fixed,
        response::{
            Body, Content, Encode, Encoded, Method,
            dispatch::{self, chunk::Chunk, route::PolicyOf},
            encoded, headers,
            status::{self, Code},
        },
    },
    request::Id,
};
use std::{
    convert::Infallible, fmt::NumBuffer, marker::PhantomData, mem::MaybeUninit, ops::ControlFlow,
    time::Instant,
};

type Output<'s, 'd, M, S> = Result<(Staged<'s, 'd, M>, S), conn::Error>;
type Parsed<Q> = <request::Wire as request::Projection<Q>>::Data<Bytes>;
type Clock<'a, R> = (&'a date::Sampled, Instant, PhantomData<fn() -> R>);

pub struct Encoder<
    'a,
    'out,
    'd,
    P: rules::Policy,
    M: release::Mode,
    A = (),
    R = (),
    const METHOD: u8 = { u8::MAX },
> {
    conn: &'a mut conn::Connection<'d, P, rules::RejectPush, Plan>,
    limit: &'a Limit,
    stream: (Target, Method),
    output: slot::Vacant<'out, Pending<'d, Initial<M>>>,
    state: response::State,
    id: Option<Id<'d>>,
    storage: A,
    clock: Clock<'a, R>,
}

impl<'out, 'd, P: rules::Policy, M: release::Mode, A, R: PolicyOf, const METHOD: u8>
    Encoder<'_, 'out, 'd, P, M, A, R, METHOD>
{
    fn stamp(&self) -> Option<R::Stamp> {
        <R::Stamp as date::Value>::at(self.clock.0, self.clock.1)
    }

    fn content(&self, status: Code) -> Result<Content, conn::Error> {
        if status.is_info() {
            return Err(conn::Error::Informational(status));
        }
        let method = match METHOD {
            code if code == Method::Other as u8 => Method::Other,
            code if code == Method::Head as u8 => Method::Head,
            code if code == Method::Connect as u8 => Method::Connect,
            _ => self.stream.1,
        };
        Ok(Content::new(method, status.as_u16()))
    }

    fn empty<S>(self, fields: impl field::Source) -> Output<'out, 'd, M, A::Owner>
    where
        A: StreamSlot<S>,
    {
        self.prepare(fields, fixed::Body::new(&[]), Boundary::End, None::<S>)
    }

    fn prepare<S, V: Body<'d, Infallible>>(
        self,
        fields: impl field::Source,
        body: V,
        boundary: Boundary,
        source: Option<S>,
    ) -> Output<'out, 'd, M, A::Owner>
    where
        A: StreamSlot<S>,
    {
        let bytes = body.len();
        let body = body.try_prepare().map_err(conn::Error::Response)?;
        let Self {
            conn,
            stream: (target, _),
            output,
            state,
            id,
            storage,
            ..
        } = self;
        let mut prepared = MaybeUninit::uninit();
        let prepared = conn
            .reply()
            .prepare(target, fields, slot::Vacant::new(&mut prepared))?;
        let state = if source.is_some() {
            response::State::Streaming
        } else {
            state
        };
        let mut initial = Initial::new(bytes, state);
        let body = V::store::<false, (), Initial<M>>(body, &mut initial, id);
        let output = sealed::defer(prepared, output, initial, body, boundary)?;
        Ok((output, storage.insert(source)))
    }

    fn encode_body<const EXACT: bool, S, V: encoded::raw::Prepared>(
        self,
        fields: impl field::Source,
        body: V,
    ) -> Output<'out, 'd, M, A::Owner>
    where
        A: StreamSlot<S>,
    {

        let mut frame = inline::Bytes::new();
        let body = match sealed::data::<EXACT, _>(body, &mut frame).map_err(conn::Error::Build)? {
            ControlFlow::Break(bytes) => {
                return self.stage_body::<S>(fields, bytes, Some(&frame));
            }
            ControlFlow::Continue(body) => body,
        };
        let (limit, body) = body.into_parts();
        let payload = encode::<EXACT, _>(body, limit).map_err(conn::Error::Build)?;
        let bytes = payload.len();
        self.stage_body::<S>(fields, bytes, (bytes != 0).then_some(payload))
    }

    fn stage_body<S>(
        self,
        fields: impl field::Source,
        bytes: usize,
        payload: Option<impl Frame<'d>>,
    ) -> Output<'out, 'd, M, A::Owner>
    where
        A: StreamSlot<S>,
    {

        let mut prepared = MaybeUninit::uninit();
        let prepared =
            self.conn
                .reply()
                .prepare(self.stream.0, fields, slot::Vacant::new(&mut prepared))?;
        let output = sealed::defer(
            prepared,
            self.output,
            Initial::new(bytes, self.state),
            payload,
            Boundary::End,
        )?;
        Ok((output, self.storage.insert(None)))
    }
}

impl<'a, 'out, 'd, P: rules::Policy, M: release::Mode, const METHOD: u8>
    Encoder<'a, 'out, 'd, P, M, (), (), METHOD>
{
    pub(in crate::manifold) fn new(
        conn: &'a mut conn::Connection<'d, P, rules::RejectPush, Plan>,
        limit: &'a Limit,
        target: Target,
        method: Method,
        output: slot::Vacant<'out, Pending<'d, Initial<M>>>,
        state: response::State,
        (clock, now): (&'a date::Sampled, Instant),
    ) -> Self {
        Self {
            conn,
            limit,
            stream: (target, method),
            output,
            state,
            id: None,
            storage: (),
            clock: (clock, now, PhantomData),
        }
    }

    pub(in crate::manifold) fn status(
        self,
        status: Code,
    ) -> Result<Staged<'out, 'd, M>, conn::Error> {
        self.content(status)?;
        let fields = date::Dated::new(Response::new(status, ()), self.stamp());
        let (reply, _) = self.empty::<dispatch::Never>(fields)?;
        Ok(reply)
    }

    fn bind<R, A>(self, storage: A) -> Encoder<'a, 'out, 'd, P, M, A, R, METHOD> {
        Encoder {
            conn: self.conn,
            limit: self.limit,
            stream: self.stream,
            output: self.output,
            state: self.state,
            id: self.id,
            storage,
            clock: (self.clock.0, self.clock.1, PhantomData),
        }
    }

    pub fn consume<D, V, A>(
        mut self,
        id: Id<'d>,
        value: V,
        source: A,
    ) -> Output<'out, 'd, M, A::Owner>
    where
        D: PolicyOf,
        V: dispatch::Emit<'d, 'd, D, Infallible>,
        A: StreamSlot<V::Stream>,
    {
        self.id = Some(id);
        value.consume(self.bind::<D, _>(source))
    }

    pub fn dispatch<R, A, B, Storage>(
        self,
        head: <<R::Request as Schema>::Head as request::Projection<R::Request>>::Data<Bytes>,
        body: B,
        app: &A,
        storage: Storage,
    ) -> Dispatched<(Staged<'out, 'd, M>, Storage::Owner)>
    where
        R: manifold::Route<A> + Invoke<'d, A, B, Infallible>,
        Storage: StreamSlot<R::Stream<'d>>,
    {
        let writer = self.bind::<R, _>(storage);
        let result = {
            let view = <<R::Request as Schema>::Head as request::Projection<R::Request>>::borrow::<
                Bytes,
            >(&head);
            let request =
                match <R::Request as Project<'d, B, Infallible>>::try_view::<&[u8]>(&view, body) {
                    Ok(request) => request,
                    Err(error) => {
                        drop(writer);
                        drop(error);
                        return Err(Ok(ErrorCode::Internal));
                    }
                };
            let result = <_ as dispatch::Emit<'_, 'd, R, Infallible>>::consume(
                <R as Invoke<'d, A, B, Infallible>>::invoke::<&[u8]>(request, app),
                writer,
            );
            drop(view);
            result
        };
        let result = result.map_err(Err)?;
        drop(head);
        Ok(result)
    }

    pub fn admit<Q, G, A>(
        self,
        raw: Parsed<Q>,
        method: &method::Method,
        app: &A,
    ) -> ControlFlow<Dispatched<Staged<'out, 'd, M>>, Parsed<Q>>
    where
        Q: Schema,
        G: guard::Guard<A>,
    {
        let result = 'guard: {
            {
                let head = raw.owner().borrow();
                let check = guard::Head::from_parts(
                    method,
                    head.form(),
                    Some(head.path()),
                    head.authority(),
                );
                if let ControlFlow::Break(reply) = G::check::<Infallible>(check, app) {
                    break 'guard <_ as dispatch::Emit<'_, 'd, (), Infallible>>::consume(
                        reply, self,
                    );
                }
            }
            return ControlFlow::Continue(raw);
        };
        drop(raw);
        ControlFlow::Break(result.map(|output| output.0).map_err(Err))
    }
}

fn encode<'d, const EXACT: bool, B: Encode>(
    body: B,
    limit: usize,
) -> Result<Buffer<'d>, storage::BuildError<consume::Error>> {
    if B::MAX_LEN <= inline::CAPACITY {
        let mut bytes = inline::Bytes::new();
        let mut output = bytes
            .try_reserve(limit)
            .map_err(storage::BuildError::Build)?;
        let written = Encoded::<EXACT>.write(body, write::raw::Slice::new(output.as_mut()))?;
        output.commit();
        bytes.truncate(written);
        Ok(Buffer::Inline(bytes))
    } else if EXACT {
        Encoded::<true>.build(body, limit).map(Buffer::Complete)
    } else {
        Encoded::<false>.build(body, limit).map(Buffer::Allocated)
    }
}

impl<'out, 'd, P, M, A, R, S, Kind, const METHOD: u8>
    dispatch::Transaction<'_, 'd, S, Infallible, Kind> for Encoder<'_, 'out, 'd, P, M, A, R, METHOD>
where
    R: PolicyOf,
    P: rules::Policy,
    M: release::Mode,
    A: StreamSlot<S>,
{
    type Done = Output<'out, 'd, M, A::Owner>;

    const RESIDENT: bool = true;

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
        let (status, fields) = Status::fields(status, fields, self.stamp());
        if !self.content(status)?.allows_data() {
            return self.empty::<S>(fields);
        }
        self.prepare(fields, body, Boundary::End, None::<S>)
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
        let (status, fields) = Status::fields(status, fields, self.stamp());
        let (length, body) = self.content(status)?.sized_static(status, body);
        self.prepare((fields, length), body, Boundary::End, None::<S>)
    }

    fn encoded<const EXACT: bool, Status: status::Source>(
        self,
        status: Status::Value,
        fields: impl field::Source<headers::Application>,
        body: impl encoded::Source<EXACT>,
    ) -> Self::Done {
        let (status, fields) = Status::fields(status, fields, self.stamp());
        if !self.content(status)?.allows_data() {
            return self.empty::<S>(fields);
        }
        let body = body
            .try_prepare()
            .map_err(|error| conn::Error::Size(error.discard().into()))?;
        self.encode_body::<EXACT, S, _>(fields, body)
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
        let (status, fields) = Status::fields(status, fields, self.stamp());
        let content = self.content(status)?;
        let mut digits = NumBuffer::new();
        let length = Length::new(
            content.length::<S, Kind>(status, source.as_ref()),
            &mut digits,
        );
        let fields = (fields, length);
        if content.allows_data() && source.is_some() {
            self.prepare(fields, fixed::Body::new(&[]), Boundary::More, source)
        } else {
            self.empty::<S>(fields)
        }
    }

    fn resident<Status: status::Source>(
        self,
        status: Status::Value,
        fields: impl field::Source<headers::Application>,
        body: Chunk<'d>,
    ) -> Self::Done
    where
        S: From<Chunk<'d>> + dispatch::Source<Kind>,
    {
        let (status, fields) = Status::fields(status, fields, self.stamp());
        let content = self.content(status)?;
        let bytes = body.owner().len();
        let mut digits = NumBuffer::new();
        let known = S::remaining(&mut S::Count::default()).is_some();
        let length = Length::new(
            (known && content.has_length(status)).then_some(bytes as u64),
            &mut digits,
        );
        let fields = (fields, length);
        if !content.allows_data() {
            return self.empty::<S>(fields);
        }
        let body = replies::try_data(body).map_err(|failed| failed.0)?;
        let mut prepared = MaybeUninit::uninit();
        let prepared =
            self.conn
                .reply()
                .prepare(self.stream.0, fields, slot::Vacant::new(&mut prepared))?;
        let (staged, source) = sealed::resident(prepared, body, self.limit)?;
        let initial = if source.is_some() {
            Initial::new(0, response::State::Streaming)
        } else {
            Initial::new(bytes, self.state)
        };
        let reply = staged.defer(self.output, initial)?;
        Ok((reply, self.storage.insert(source.map(S::from))))
    }
}
