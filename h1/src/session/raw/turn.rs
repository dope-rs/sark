use crate::{
    pump,
    server::deadline,
    session::{self, BodySlot, Completion, Flow, Request, Slot, output, publish, reject, upgrade},
    switch,
    wire::{self, InputError, head::Connection, parsing::Rejection, recv::BODY_CAPACITY, response},
};
use core::{borrow::Borrow, str};
use dope::manifold::network::conn::setup::Native;
use dope::{
    core::driver::route::Identity,
    manifold::network::{
        conn::egress::exec,
        listener::conn::{self, write},
        wire::Spec,
    },
    net::link::egress::data,
};
use o3::{buffer::bytes::window::Snapshot, mem};
use sark_core::{
    body::{admit, credit, flow},
    duplex::{self, machine::Machine},
    life::{exchange, sequence},
    request::{Read, Wire},
    route::{Project, Schema},
};
use sark_http::field::date;
use sark_http::{
    h1::{field::expect, head::line},
    payload::fixed,
    request::{self, span::Span},
};
use sark_ws::server;

pub struct Turn<'a, 'd, A, S, T: switch::Engine<'d>, C, K> {
    pub clock: &'a date::Clock,
    pub id: K,
    pub receive: &'a mut session::raw::Receive,
    pub writer: session::Writer<'a, 'd, A, S, C>,
    pub transitions: &'a mut T,
    pub tail: &'a mut pump::Tail<T::Staged>,
    pub origin: usize,
    pub progress: deadline::Progress,
}

/// # Safety
/// Each present span must have been recorded in this unchanged head.
unsafe fn header(bytes: &[u8], span: Option<Span>) -> Option<&[u8]> {
    let span = span?;
    Some(unsafe { bytes.get_unchecked(span.start()..span.end()) })
}

impl<'d, Root: Request, A: output::Activity, S, T: switch::Engine<'d>, C: Default, ID: Identity, L>
    session::raw::RequestScope<'_, Root, Turn<'_, 'd, A, S, T, C, conn::Id<'d, ID>>, L>
{
    /// # Safety
    /// State owns the rejected request. Source holds its remaining fields. Its output is unwritten.
    pub unsafe fn reject<'step, 'turn, W, D, Source>(
        self,
        input: &mut crate::Cursor<'_, '_>,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        source: Source,
        reason: Rejection<'d>,
        native: session::Ready<'step, 'turn, '_, '_, 'd, D, ID, W, L>,
    ) -> session::Step<'step, 'turn, 'd>
    where
        W: Spec + 'd,
        D: session::Dispatch<'d, ID, W, L, Request = Root, Activity = A, Switch = T>,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, Response = C, TransportTag: 'd>,
    {
        let state = self.state;
        let turn = unsafe { &mut *self.turn };
        let life = self.life;
        reject::<_, L, true>(life, exchange, reason, &mut turn.writer.output.reason);
        drop(source);
        turn.writer.capture = Default::default();
        native.idle(turn, unsafe { &*state }, input, life, None)
    }

    /// # Safety
    /// The selected request owns the incomplete body on this turn.
    pub(super) unsafe fn await_body<'step, 'turn, W, D, Source>(
        self,
        (input, source): (&mut crate::Cursor<'_, '_>, Source),
        expect: expect::Decision,
        native: session::Ready<'step, 'turn, '_, '_, 'd, D, ID, W, L>,
    ) -> session::Step<'step, 'turn, 'd>
    where
        W: Spec + 'd,
        D: session::Dispatch<'d, ID, W, L, Request = Root, Activity = A, Switch = T>,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, Response = C, TransportTag: 'd>,
    {
        input.consume_max(usize::MAX);
        drop(source);
        let turn = unsafe { &mut *self.turn };
        turn.writer.capture = Default::default();
        if expect.is_continue() {
            let (native, done) = native.take();
            if let Err(error) = turn.settle(input, None) {
                drop(native);
                return done.finish(Err(error));
            }
            done.finish(
                turn.writer
                    .finish_fixed(native, crate::CONTINUE_100, self.life, turn.id),
            )
        } else {
            native.idle(turn, unsafe { &*self.state }, input, self.life, None)
        }
    }

    /// # Safety
    /// The route owns `state`. Layout and header spans were admitted from this unchanged input.
    pub unsafe fn upgrade<
        'step,
        'turn,
        'input,
        'cursor: 'input,
        'fresh: 'input,
        'env,
        const FAMILY: usize,
        D,
        R,
        State,
        W,
        O,
    >(
        self,
        parsed: session::raw::Parsed<
            O,
            <R::Request as request::Fields>::RawHeaders,
            <R::Request as Schema>::RawParams,
        >,
        message: session::raw::Message<conn::Id<'d, ID>, ()>,
        protocol: ([u8; 28], Option<Span>, Option<Span>),
        app: &'env State,
        mut native: session::Ready<'step, 'turn, '_, '_, 'd, D, ID, W, L>,
    ) -> session::Step<'step, 'turn, 'd>
    where
        'd: 'env,
        W: Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, Response = C, TransportTag: 'd>,
        R: server::Upgrade<'env, State>,
        D: session::Dispatch<'d, ID, W, L, Request = Root, Activity = A, Switch = T>
            + duplex::Construct<server::Session<R::Handler>, FAMILY, Output: duplex::Session<'d>>,
        T: switch::Engine<
                'd,
                Raw = Machine<
                    'd,
                    <D as duplex::Construct<server::Session<R::Handler>, FAMILY>>::Output,
                >,
            >,
        R::Request: for<'value, 'frame> Project<
                'd,
                &'value mut <<R::Request as Schema>::Body as flow::raw::Buffer<'d>>::Ready<'frame>,
            >,
        <R::Request as Schema>::Head: Read<R::Request>,
        O: session::raw::ReadHead<
                'input,
                'cursor,
                'fresh,
                R::Request,
                Wire,
                line::Request<Snapshot<BODY_CAPACITY>>,
            >,
        O::Head: Borrow<line::Request<O::Wire>>,
    {
        use server::app::Sink;

        let session::raw::Parsed {
            origin,
            end,
            mut fields,
            params,
            layout,
        } = parsed;
        let consumed = end.wire_len().get() as usize;
        let exchange = message.exchange;
        let life = &mut *self.life;
        let request = Borrow::<line::Request<O::Wire>>::borrow(origin.head());
        let denied = 'head: {
            {
                let mut proof = life.body(exchange);
                credit::Mutation::Head.record(&mut proof);
                if let Err(response) = fields.admit_line::<R::Request, O::Wire>(request) {
                    break 'head Rejection::Close(response);
                }
            }
            let parsed =
                match unsafe { origin.borrowed(end.wire_len(), layout, params, fields.raw) } {
                    Ok(parsed) => parsed,
                    Err(error) => break 'head Rejection::Failed(error),
                };
            let empty = match <<R::Request as Schema>::Body as flow::raw::Buffer<'d>>::INTAKE
                .retention()
            {
                admit::Retention::Retained => match origin.input().try_get(consumed..consumed) {
                    Ok(bytes) => bytes.as_slice(),
                    Err(error) => {
                        break 'head Rejection::Failed(wire::Failure::Input(InputError::Range(
                            error,
                        )));
                    }
                },
                admit::Retention::Discarded => &[],
            };
            let bytes = *parsed.owner().owner();
            let host = parsed.owner().authority();
            let parsed = <<R::Request as Schema>::Head as Read<R::Request>>::project(parsed);
            let denied = 'open: {
                let raw = {
                    let mut ready =
                        <<R::Request as Schema>::Body as flow::raw::Buffer<'d>>::empty_at(empty);
                    match upgrade::open::<R, State, &[u8], _>(&parsed, &mut ready, app) {
                        Ok(raw) => raw,
                        Err(error) => break 'open Rejection::Failed(error),
                    }
                };
                let (accept, site, cookie) = protocol;
                let handler = raw.handler();
                if let Err(error) =
                    server::Response::upgrade_into(native.get_mut().header(), &accept)
                {
                    handler.failed(server::Error::Capacity(error));
                    break 'open Rejection::Failed(wire::Failure::Output(
                        response::Error::ValueCapacity(error).into(),
                    ));
                }
                let denied = 'written: {
                    let (Some(host), Ok(target)) = (host, str::from_utf8(request.target())) else {
                        break 'written Rejection::Failed(wire::Failure::BadRequest);
                    };
                    let Ok(host) = str::from_utf8(host) else {
                        break 'written Rejection::Failed(wire::Failure::BadRequest);
                    };
                    if let Err(error) = handler.opening(server::Opening {
                        authority: host,
                        target,
                        // SAFETY: both spans belong to the bound head which owns these bytes.
                        origin: unsafe { header(bytes, site) },
                        cookie: unsafe { header(bytes, cookie) },
                    }) {
                        handler.failed(error);
                        break 'written Rejection::Close(fixed::Body::new(
                            server::Response::FORBIDDEN,
                        ));
                    }
                    let raw = Machine::new(D::construct(raw));
                    drop(parsed);
                    let (input, source) = origin.into_parts();
                    let (native, done) = native.take();
                    return done.finish(unsafe {
                        upgrade::raw::stage::<true, true, D, ID, W, L, _>(
                            self, message, input, consumed, source, raw, native,
                        )
                    });
                };
                native
                    .get_mut()
                    .truncate(unsafe { (*self.turn).writer.checkpoint });
                denied
            };
            drop(parsed);
            let (input, source) = origin.into_parts();
            drop(source);
            return unsafe { self.reject(input, exchange, (), denied, native) };
        };
        let (input, source) = origin.into_parts();
        unsafe { self.reject(input, exchange, source, denied, native) }
    }
}

impl<'d, A: output::Activity, S, T: switch::Engine<'d>, C: Default, ID: Identity>
    Turn<'_, 'd, A, S, T, C, conn::Id<'d, ID>>
{
    /// # Safety
    /// State, input and source belong to this rejected request on the current turn.
    pub unsafe fn reject<'step, 'turn, W, L, D, Source>(
        &mut self,
        state: *const D::Request,
        input: &mut crate::Cursor<'_, '_>,
        life: &mut L,
        source: Source,
        reason: impl Into<Rejection<'d>>,
        native: session::Ready<'step, 'turn, '_, '_, 'd, D, ID, W, L>,
    ) -> session::Step<'step, 'turn, 'd>
    where
        W: Spec + 'd,
        D: session::Dispatch<'d, ID, W, L, Activity = A, Switch = T>,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, Response = C, TransportTag: 'd>,
    {
        let exchange = life.open(&mut self.writer.output.session, self.id);
        // SAFETY: reject only observes the request root after dropping its source.
        unsafe {
            session::raw::RequestScope::new(state.cast_mut(), self, life).reject(
                input,
                exchange,
                source,
                reason.into(),
                native,
            )
        }
    }

    pub(in crate::session) fn settle(
        &mut self,
        input: &mut crate::Cursor<'_, '_>,
        staged: Option<T::Staged>,
    ) -> Result<(), pump::Reject> {
        *self.tail = input.settle(
            staged,
            self.origin,
            matches!(self.writer.connection, Connection::Close)
                || self.writer.output.reason.is_some(),
        )?;
        self.writer.output.connection = self.writer.connection;
        Ok(())
    }

    pub fn complete<'turn, W, B, M, const MEASURED: bool, L, N: Native<'d>>(
        &mut self,
        input: &mut crate::Cursor<'_, '_>,
        native: BodySlot<
            '_,
            'turn,
            '_,
            '_,
            'd,
            conn::Bundle<'d, ID, W, B, L::TransportTag, M, N>,
            MEASURED,
        >,
        life: &mut L,
    ) -> Completion<'turn, 'd>
    where
        W: Spec + 'd,
        B: data::raw::Payload<'d>,
        M: exec::Mode,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, Response = C, TransportTag: 'd>,
    {
        self.settle(input, None)?;
        Ok(publish(
            native,
            life,
            &mut self.writer.output.session,
            self.id,
            self.writer.connection,
        )
        .map(|()| Flow::Continue))
    }

    pub(in crate::session) fn idle<'turn, 'r, W, B, M, L, R: Request + 'r>(
        &mut self,
        pending: impl Into<Option<&'r R>>,
        input: &mut crate::Cursor<'_, '_>,
        native: Slot<'_, 'turn, '_, '_, 'd, ID, W, B, L::TransportTag, M, impl Native<'d>>,
        life: &mut L,
        started: Option<super::Started>,
    ) -> Completion<'turn, 'd>
    where
        W: Spec + 'd,
        B: data::raw::Payload<'d>,
        fixed::Body<'d>: mem::raw::Convert<B>,
        M: exec::Mode,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, Response = C, TransportTag: 'd>,
    {
        self.settle(input, None)?;
        if let Some(reason) = self.writer.output.reason {
            let body = if native.written().get() == 0 {
                self.writer.output.reason = None;
                self.writer.output.connection = Connection::Close;
                self.writer.connection = Connection::Close;
                reason
            } else {
                fixed::Body::new(&[])
            };
            return self.writer.finish_fixed(native, body, life, self.id);
        }
        let active = started.is_some() || self.writer.output.active.is_active();
        if active {
            self.writer.connection = Connection::KeepAlive;
        }
        let end = self.writer.connection.into();
        let work = if self.writer.checkpoint == 0 && pending.into().is_some_and(Request::has_work) {
            write::raw::Turn::finish_wake(native, end);
            None
        } else {
            write::raw::Turn::finish(native, end)
        };
        Ok(Ok(if active {
            Flow::Admitted(if started.is_some() { work } else { None })
        } else {
            Flow::Continue
        }))
    }

    pub(in crate::session) fn finish<'turn, W, B, K, M>(
        &mut self,
        input: &mut crate::Cursor<'_, '_>,
        native: Slot<'_, 'turn, '_, '_, 'd, ID, W, B, K, M, impl Native<'d>>,
        staged: Option<T::Staged>,
    ) -> Completion<'turn, 'd>
    where
        W: Spec + 'd,
        B: data::raw::Payload<'d>,
        K: Copy + 'd,
        M: exec::Mode,
    {
        self.settle(input, staged)?;
        let end = self.writer.connection.into();
        drop(write::raw::Turn::finish(native, end));
        Ok(Ok(Flow::Continue))
    }

    pub fn stream<'turn, W, B, K, M>(
        &mut self,
        input: &mut crate::Cursor<'_, '_>,
        native: Slot<'_, 'turn, '_, '_, 'd, ID, W, B, K, M, impl Native<'d>>,
    ) -> Completion<'turn, 'd>
    where
        W: Spec + 'd,
        B: data::raw::Payload<'d>,
        K: Copy + 'd,
        M: exec::Mode,
    {
        self.settle(input, None)?;
        let flow = if self.writer.output.reason.is_none() {
            self.writer.connection = Connection::KeepAlive;
            Flow::Admitted(None)
        } else {
            Flow::Continue
        };
        let end = self.writer.connection.into();
        drop(write::raw::Turn::finish(native, end));
        Ok(Ok(flow))
    }
}
