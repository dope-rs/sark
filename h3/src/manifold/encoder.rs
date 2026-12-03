use std::{
    convert::Infallible,
    marker::PhantomData,
    mem::{self, MaybeUninit},
    ops::ControlFlow,
    ptr,
};

use crate::{
    conn::{
        self,
        io::{Prepared, replies},
    },
    frame::ErrorCode,
    manifold::requests,
    stream::Target,
};
use dope_quic::{
    stream::{release, send::Buffer},
    wire::stream,
};
use o3::{
    buffer::{
        hold::{self, evidence::Off},
        resident, segments,
        storage::{self, inline},
        write::{self, consume},
    },
    mem::slot,
};
use sark_core::{
    life::{self, exchange, mode::Disabled, response::Sink},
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
    owner::evidence::{self, Sink as _},
    payload::{
        fixed,
        response::{
            Body, Content, Destination, Method, dispatch, encoded, headers,
            status::{self, Code},
        },
    },
    request::Id,
};

struct Initial<M: release::Mode> {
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
    fn new(state: response::State) -> Self {
        Self {
            body_bytes: 0,
            linked: M::Projection::default(),
            copied: false,
            state,
        }
    }
}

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
    output: Output<'out, 'd, O::Retention>,
    id: Option<Id<'d>>,
    storage: A,
    mode: PhantomData<(O, C)>,
}

impl<'a, 'out, 'd, P: rules::Policy> Encoder<'a, 'out, 'd, P> {
    pub(in crate::manifold) fn new<O, C: Copy>(
        conn: &'a mut conn::Connection<'d, P, rules::RejectPush, Plan>,
        target: Target,
        method: Method,
        output: slot::raw::Vacant<'out, Pending<'d, O::Retention>>,
        state: response::State,
    ) -> Encoder<'a, 'out, 'd, P, (), O, C>
    where
        O: life::Mode<C, stream::Id, Retention: release::Mode>,
    {
        Encoder {
            conn,
            target,
            method,
            output: Output::new(output, state),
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
}

impl<'a, 'out, 'd, P: rules::Policy, A, O, C: Copy> Encoder<'a, 'out, 'd, P, A, O, C>
where
    O: life::Mode<C, stream::Id, Retention: release::Mode>,
{
    fn empty<S, H: field::Source<headers::Application>>(
        self,
        status: Code,
        fields: H,
    ) -> Result<
        (
            slot::Occupied<'out, Pending<'d, O::Retention>>,
            <A as StreamSlot<S>>::Owner,
        ),
        conn::Error,
    >
    where
        A: StreamSlot<S>,
    {
        let Self {
            conn,
            target,
            mut output,
            storage,
            ..
        } = self;
        let prepared = conn
            .reply()
            .prepare(target, Response::new(status, fields))?;
        output.initial().body_bytes = 0;
        let reply = output.finish(prepared, None, Boundary::End)?;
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
            slot::Occupied<'out, Pending<'d, O::Retention>>,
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
            mut output,
            id,
            storage,
            ..
        } = self;
        let prepared = conn.reply().prepare(target, fields)?;
        let initial = output.initial();
        initial.body_bytes = bytes;
        if source.is_some() {
            initial.state = response::State::Streaming;
        }
        let body = V::store::<false, S, Initial<O::Retention>>(body, initial, id);
        let output = output.finish(prepared, body, boundary)?;
        Ok((output, <A as StreamSlot<S>>::insert(storage, source)))
    }
}

impl<'place, 'd, M: release::Mode, S> Destination<'place, 'd, S, Infallible> for Initial<M>
where
    Self: 'place,
{
    type Place = &'place mut Self;
    type Stored = Option<Buffer<'d>>;

    fn empty(_: Self::Place) -> Self::Stored {
        None
    }

    fn owned(_: Self::Place, body: storage::NonEmpty<Vec<u8>>) -> Self::Stored {
        Some(Buffer::Owned(body.into_storage()))
    }

    fn allocated(output: Self::Place, body: storage::NonEmpty<storage::Owned>) -> Self::Stored {
        if M::ENABLED {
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
        } else if M::ENABLED {
            output.linked = hold::Charge::default().into();
        }
        Some(Buffer::from(
            segments::raw::Data::<'d, (), Infallible>::from(storage::NonEmpty::<
                storage::Shared<resident::State<'d>>,
            >::from(body)),
        ))
    }

    fn retained<const INPUT: bool>(
        output: Self::Place,
        body: segments::raw::Data<'d, (), Infallible>,
    ) -> Self::Stored {
        if M::ENABLED {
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
        Some(Buffer::from(
            segments::raw::Data::<'d, (), Infallible>::from(storage::NonEmpty::<
                storage::Shared<resident::State<'d>>,
            >::from(body)),
        ))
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
    type Done = Result<
        (
            slot::Occupied<'out, Pending<'d, O::Retention>>,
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
            return self.empty::<S, _>(status, fields);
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
            return self.empty::<S, _>(status, fields);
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
            mut output,
            storage,
            ..
        } = self;
        let prepared = conn
            .reply()
            .prepare(target, Response::new(status, fields))?;
        output.initial().body_bytes = bytes;
        if O::ENABLED && payload.is_some() {
            output.initial().linked = hold::Charge::default().into();
        }
        let output = output.finish(prepared, payload, Boundary::End)?;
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
        let status = Status::code(status);
        let content = self.content(status)?;
        if matches!(
            content,
            Content::Forbidden | Content::Suppressed | Content::Empty
        ) {
            return self.empty::<S, _>(status, fields);
        }
        let Some(source) = source else {
            return self.empty::<S, _>(status, fields);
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
    O: life::Mode<C, stream::Id, Retention: release::Mode>,
{
    pub(in crate::manifold) fn status(
        self,
        status: Code,
    ) -> Result<slot::Occupied<'out, Pending<'d, O::Retention>>, conn::Error> {
        self.content(status)?;
        let (reply, ()) = self.empty::<dispatch::Never, _>(status, ())?;
        Ok(reply)
    }

    pub fn consume<D, V, A>(
        self,
        id: Id<'d>,
        value: V,
        source: A,
    ) -> Result<(slot::Occupied<'out, Pending<'d, O::Retention>>, A::Owner), conn::Error>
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
        <V as dispatch::Response<'d, 'd, D, Infallible>>::consume(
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
        )
    }

    pub fn dispatch<R, A, B, Storage>(
        self,
        head: <<R::Request as Schema>::Head as request::Projection<R::Request>>::Data<Bytes>,
        body: B,
        app: &A,
        storage: Storage,
    ) -> Result<
        (
            slot::Occupied<'out, Pending<'d, O::Retention>>,
            Storage::Owner,
        ),
        Result<ErrorCode, conn::Error>,
    >
    where
        R: manifold::Route<A> + Invoke<'d, A, B, Infallible>,
        Storage: StreamSlot<R::Stream<'d>>,
    {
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
            let view =
                <<R::Request as Schema>::Head as request::Projection<R::Request>>::borrow::<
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
            let result = <_ as dispatch::Response<'_, 'd, R, Infallible>>::consume(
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
        raw: request::raw::Parsed<request::Head<Bytes, Q::Frame>, Q>,
        method: &method::Method,
        app: &A,
    ) -> ControlFlow<
        Result<slot::Occupied<'out, Pending<'d, O::Retention>>, Result<ErrorCode, conn::Error>>,
        request::raw::Parsed<request::Head<Bytes, Q::Frame>, Q>,
    >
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
        ControlFlow::Break(result.map(|(reply, ())| reply).map_err(Err))
    }
}

struct Output<'a, 'd, M: release::Mode> {
    owner: slot::raw::Vacant<'a, Pending<'d, M>>,
}

impl<'a, 'd, M: release::Mode> Output<'a, 'd, M> {
    fn new(mut owner: slot::raw::Vacant<'a, Pending<'d, M>>, state: response::State) -> Self {
        // SAFETY: the vacancy exclusively owns this metadata field.
        unsafe {
            ptr::addr_of_mut!((*owner.get_mut().as_mut_ptr()).initial).write(Initial::new(state))
        };
        Self { owner }
    }

    fn initial(&mut self) -> &mut Initial<M> {
        // SAFETY: construction initialized this field; the output is still unpublished.
        unsafe { &mut *ptr::addr_of_mut!((*self.owner.get_mut().as_mut_ptr()).initial) }
    }

    fn finish(
        self,
        prepared: Prepared<'_, 'd>,
        body: Option<Buffer<'d>>,
        boundary: Boundary,
    ) -> Result<slot::Occupied<'a, Pending<'d, M>>, conn::Error> {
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
        let mut owner = self.owner;
        let place = owner.get_mut().as_mut_ptr();
        // SAFETY: metadata is initialized; this disjoint reply field remains vacant.
        let reply = unsafe {
            slot::raw::Vacant::new(
                &mut *ptr::addr_of_mut!((*place).reply).cast::<MaybeUninit<replies::Pending<'d>>>(),
            )
        };
        let reply = prepared.defer(body, boundary, reply)?;
        mem::forget(reply.into_uninit());
        // SAFETY: both fields are initialized and the temporary field owner is disarmed.
        Ok(unsafe { owner.assume_init() })
    }
}

impl<'d, M: release::Mode> Pending<'d, M> {
    pub(in crate::manifold) fn send<'a, P: rules::Policy, C: Copy, O>(
        owner: slot::Occupied<'a, Self>,
        conn: &mut conn::Connection<'d, P, rules::RejectPush, Plan>,
        id: requests::Id,
        life: &mut O,
        flow: exchange::Id<C, stream::Id>,
    ) -> Result<ControlFlow<slot::Occupied<'a, Self>, response::State>, conn::Error>
    where
        O: life::Mode<C, stream::Id, Retention = M>,
    {
        let mut vacant = owner.into_uninit();
        let place = vacant.get_mut().as_mut_ptr();
        let reply = unsafe { ptr::addr_of_mut!((*place).reply) };
        mem::forget(vacant);
        let reply = unsafe {
            slot::raw::Vacant::new(&mut *reply.cast::<mem::MaybeUninit<replies::Pending<'d>>>())
                .assume_init()
        };
        let sent = replies::Pending::send::<M, _, _, _>(reply, conn.reply(), id.target())?;
        match sent {
            ControlFlow::Break(reply) => {
                mem::forget(reply.into_uninit());
                Ok(ControlFlow::Break(unsafe {
                    slot::raw::Vacant::new(&mut *place.cast::<mem::MaybeUninit<Self>>())
                        .assume_init()
                }))
            }
            ControlFlow::Continue(charge) => {
                let bytes = unsafe { ptr::addr_of!((*place).initial.body_bytes).read() };
                let copied = unsafe { ptr::addr_of!((*place).initial.copied).read() };
                let linked = unsafe { ptr::addr_of!((*place).initial.linked).read() };
                let state = unsafe { ptr::addr_of!((*place).initial.state).read() };
                if O::ENABLED && copied {
                    Sink::new(life, flow).copied(evidence::Copy::borrowed(bytes));
                }
                if O::ENABLED {
                    life.observe(life::Event::ResponseCommitted {
                        exchange: flow,
                        body_bytes: bytes,
                        charge: charge.into(),
                        linked: linked.into(),
                    });
                }
                Ok(ControlFlow::Continue(state))
            }
        }
    }

    pub(in crate::manifold) fn discard<P: rules::Policy>(
        owner: slot::Occupied<'_, Self>,
        conn: &mut conn::Connection<'d, P, rules::RejectPush, Plan>,
        id: requests::Id,
    ) {
        let mut vacant = owner.into_uninit();
        let place = vacant.get_mut().as_mut_ptr();
        let reply = unsafe { ptr::addr_of_mut!((*place).reply) };
        mem::forget(vacant);
        let reply = unsafe {
            slot::raw::Vacant::new(&mut *reply.cast::<mem::MaybeUninit<replies::Pending<'d>>>())
                .assume_init()
        };
        replies::Pending::discard(reply, conn.reply(), id.target());
    }
}
