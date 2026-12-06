pub mod pending;

use pending::Initial;

use crate::{
    conn::{self, io::replies::Pending},
    frame::ErrorCode,
    stream::Target,
};
use dope_quic::{
    stream::{release, send::Buffer},
    wire::stream,
};
use o3::{
    buffer::{
        storage::{self, inline},
        write::{self, consume},
    },
    mem::slot,
};
use sark_core::{
    life::{self, mode::Disabled},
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
        self, Response,
        metadata::{
            block::Plan,
            section::{rules, storage::Bytes},
        },
    },
    method,
    payload::{
        fixed,
        response::{
            Body, Content, Method, dispatch, encoded, headers,
            status::{self, Code},
        },
    },
    request::Id,
};
use std::{convert::Infallible, fmt::NumBuffer, marker::PhantomData, ops::ControlFlow};

pub(in crate::manifold) type Reply<'s, 'd, M> = slot::Occupied<'s, Pending<'d, Initial<M>>>;
pub(in crate::manifold) type Output<'s, 'd, M, S, E = conn::Error> =
    Result<(Reply<'s, 'd, M>, S), E>;
pub(in crate::manifold) type DispatchError = Result<ErrorCode, conn::Error>;
type Parsed<Q> = <request::Wire as request::Projection<Q>>::Data<Bytes>;

pub struct Encoder<
    'a,
    'out,
    'd,
    P: rules::Policy = rules::RetainRaw,
    A = (),
    O: life::Mode<C, stream::Id, Retention: release::Mode> = Disabled,
    C: Copy = (),
> {
    conn: &'a mut conn::Connection<'d, P, rules::RejectPush, Plan>,
    target: Target,
    method: Method,
    output: slot::raw::Vacant<'out, Pending<'d, Initial<O::Retention>>>,
    state: response::State,
    id: Option<Id<'d>>,
    storage: A,
    mode: PhantomData<(O, C)>,
}

impl<'a, 'out, 'd, P: rules::Policy> Encoder<'a, 'out, 'd, P> {
    pub(in crate::manifold) fn new<O, C: Copy>(
        conn: &'a mut conn::Connection<'d, P, rules::RejectPush, Plan>,
        target: Target,
        method: Method,
        output: slot::raw::Vacant<'out, Pending<'d, Initial<O::Retention>>>,
        state: response::State,
    ) -> Encoder<'a, 'out, 'd, P, (), O, C>
    where
        O: life::Mode<C, stream::Id, Retention: release::Mode>,
    {
        Encoder {
            conn,
            target,
            method,
            output,
            state,
            id: None,
            storage: (),
            mode: PhantomData,
        }
    }
}

impl<'a, 'out, 'd, P: rules::Policy, A, O, C: Copy> Encoder<'a, 'out, 'd, P, A, O, C>
where
    O: life::Mode<C, stream::Id, Retention: release::Mode>,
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

    fn empty<S, H: field::Source>(self, fields: H) -> Output<'out, 'd, O::Retention, A::Owner>
    where
        A: StreamSlot<S>,
    {
        let Self {
            conn,
            target,
            output,
            state,
            storage,
            ..
        } = self;
        let prepared = conn.reply().prepare(target, fields)?;
        let reply = prepared.defer(output, Initial::new(0, state), None, Boundary::End)?;
        Ok((reply, <A as StreamSlot<S>>::insert(storage, None)))
    }

    fn prepare<S, H: field::Source, V: Body<'d, Infallible>>(
        self,
        fields: H,
        body: V,
        boundary: Boundary,
        source: Option<S>,
    ) -> Output<'out, 'd, O::Retention, A::Owner>
    where
        A: StreamSlot<S>,
    {
        let bytes = body.len();
        let body = body.try_prepare().map_err(conn::Error::Response)?;
        let Self {
            conn,
            target,
            output,
            state,
            id,
            storage,
            ..
        } = self;
        let prepared = conn.reply().prepare(target, fields)?;
        let state = if source.is_some() {
            response::State::Streaming
        } else {
            state
        };
        let mut initial = Initial::new(bytes, state);
        let body = V::store::<false, S, Initial<O::Retention>>(body, &mut initial, id);
        let output = prepared.defer(output, initial, body, boundary)?;
        Ok((output, <A as StreamSlot<S>>::insert(storage, source)))
    }
}

impl<'a, 'out, 'd, P: rules::Policy, O, C: Copy> Encoder<'a, 'out, 'd, P, (), O, C>
where
    O: life::Mode<C, stream::Id, Retention: release::Mode>,
{
    pub(in crate::manifold) fn status(
        self,
        status: Code,
    ) -> Result<Reply<'out, 'd, O::Retention>, conn::Error> {
        self.content(status)?;
        let (reply, _) = self.empty::<dispatch::Never, _>(Response::new(status, ()))?;
        Ok(reply)
    }

    pub fn consume<D, V, A>(
        self,
        id: Id<'d>,
        value: V,
        source: A,
    ) -> Output<'out, 'd, O::Retention, A::Owner>
    where
        V: dispatch::Emit<'d, 'd, D, Infallible>,
        A: StreamSlot<V::Stream>,
    {
        let Self {
            conn,
            target,
            method,
            output,
            state,
            ..
        } = self;
        <V as dispatch::Emit<'d, 'd, D, Infallible>>::consume(
            value,
            Encoder {
                conn,
                target,
                method,
                output,
                state,
                id: Some(id),
                storage: source,
                mode: PhantomData::<(O, C)>,
            },
        )
    }

    pub fn dispatch<R, A, B, Storage>(
        self,
        head: <<R::Request as Schema>::Head as request::Projection<R::Request>>::Data<Bytes>,
        body: B,
        app: &A,
        storage: Storage,
    ) -> Output<'out, 'd, O::Retention, Storage::Owner, DispatchError>
    where
        R: manifold::Route<A> + Invoke<'d, A, B, Infallible>,
        Storage: StreamSlot<R::Stream<'d>>,
    {
        let Self {
            conn,
            target,
            method,
            output,
            state,
            id,
            ..
        } = self;
        let writer = Encoder {
            conn,
            target,
            method,
            output,
            state,
            id,
            storage,
            mode: PhantomData::<(O, C)>,
        };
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
    ) -> ControlFlow<Result<Reply<'out, 'd, O::Retention>, DispatchError>, Parsed<Q>>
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

fn encode<'d, const EXACT: bool, B: encoded::Source<EXACT>>(
    body: B,
    limit: usize,
) -> Result<Buffer<'d>, storage::BuildError<consume::Error>> {
    if B::MAX_LEN <= inline::CAPACITY {
        let mut bytes = inline::Bytes::new();
        let mut output = bytes
            .try_reserve(limit)
            .map_err(storage::BuildError::Build)?;
        let written = encoded::write::<EXACT, _, _>(body, write::raw::Slice::new(output.as_mut()))?;
        output.commit();
        bytes.truncate(written);
        Ok(Buffer::Inline(bytes))
    } else if EXACT {
        encoded::build::<_, storage::Exact>(body, limit).map(Buffer::Complete)
    } else {
        encoded::build::<_, storage::Owned>(body, limit).map(Buffer::Allocated)
    }
}

impl<'a, 'out, 'response, 'd: 'response, P: rules::Policy, A: StreamSlot<S>, O, C: Copy, S, Kind>
    dispatch::Transaction<'response, 'd, S, Infallible, Kind> for Encoder<'a, 'out, 'd, P, A, O, C>
where
    O: life::Mode<C, stream::Id, Retention: release::Mode>,
{
    type Done = Output<'out, 'd, O::Retention, A::Owner>;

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
        let (status, fields) = Status::fields(status, fields);
        if self.omit(status)? {
            return self.empty::<S, _>(fields);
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
        let (status, fields) = Status::fields(status, fields);
        let length = field::Entry::content_length::<N>();
        let (length, bytes): (_, &[u8]) = match self.content(status)? {
            Content::Allowed => (Some(length), body),
            Content::Suppressed => ((status != Code::RESET_CONTENT).then_some(length), &[]),
            Content::Forbidden | Content::Empty => (None, &[]),
            Content::Tunnel => (None, body),
        };
        self.prepare(
            (fields, length),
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
        let (status, fields) = Status::fields(status, fields);
        if self.omit(status)? {
            return self.empty::<S, _>(fields);
        }
        let limit = match body.try_limit() {
            Ok(limit) => limit,
            Err(error) => {
                drop(body);
                return Err(conn::Error::Size(error.into()));
            }
        };
        let payload = encode::<EXACT, _>(body, limit).map_err(conn::Error::Build)?;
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
            state,
            storage,
            ..
        } = self;
        let prepared = conn.reply().prepare(target, fields)?;
        let output = prepared.defer(output, Initial::new(bytes, state), payload, Boundary::End)?;
        Ok((output, <A as StreamSlot<S>>::insert(storage, None)))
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
        let (status, fields) = Status::fields(status, fields);
        let content = self.content(status)?;
        let mut digits = NumBuffer::new();
        let length = content
            .length::<S, Kind>(status, source.as_ref())
            .map(|length| field::Entry::content_length_in(length, &mut digits));
        let fields = (fields, length);
        if matches!(content, Content::Allowed | Content::Tunnel) && source.is_some() {
            self.prepare(fields, fixed::Body::new(&[]), Boundary::More, source)
        } else {
            self.empty::<S, _>(fields)
        }
    }
}
