use crate::{
    pump,
    server::{date, deadline},
    session::{self, Completion, Empty, Flow, Full, Request, output, publish, reject, upgrade},
    switch,
    wire::{self, InputError, head::Connection, parsing::Rejection, recv, response},
};
use core::{borrow::Borrow, str};
use dope::{
    core::driver::route::Identity,
    manifold::network::{
        conn::egress::exec,
        listener::conn::{self, write},
        wire::Spec,
    },
    net::link::egress::data,
};
use o3::mem;
use sark_core::{
    body::{admit, credit, flow},
    duplex::{self, machine::Machine},
    life::{exchange, sequence},
    manifold::Content,
    request::{Read, Wire},
    route::{Project, Schema, field::query},
};
use sark_http::{
    h1::{
        codec::canned,
        head::{self, line},
    },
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
    pub remaining: u32,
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
    /// State is the original request; Source holds its only remaining field ownership.
    pub unsafe fn reject<'out, 'n, 'w, W, B, K, M, Source>(
        self,
        input: &mut crate::Cursor<'_, '_>,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        source: Source,
        reason: Rejection<'d>,
        mut native: Empty<'out, 'n, 'w, 'd, ID, W, B, K, M>,
    ) -> Completion
    where
        'd: 'n + 'w,
        W: Spec + 'd,
        B: data::raw::Payload<'d>,
        fixed::Body<'d>: mem::raw::Convert<B>,
        K: Copy + Default + 'd,
        M: exec::Mode,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, Response = C, TransportTag = K>,
    {
        let state = self.state;
        let turn = unsafe { &mut *self.turn };
        let life = self.life;
        turn.receive.ranges.clear();
        reject::<_, L, true>(life, exchange, reason, &mut turn.writer.output.reason);
        drop(source);
        turn.writer.rewind(&mut native);
        unsafe { turn.idle(state, input, native, life) }
    }

    /// # Safety
    /// The route owns `state`. Layout and header spans were admitted from this unchanged input.
    pub unsafe fn upgrade<
        'input,
        'cursor: 'input,
        'fresh: 'input,
        'out,
        'a,
        'w,
        'env,
        const FRESH: bool,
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
        mut native: session::Native<'out, 'a, 'w, 'd, D, ID, W, L>,
    ) -> Completion
    where
        'd: 'a + 'w + 'env,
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
                FRESH,
                R::Request,
                Wire,
                line::Request<recv::Buffer>,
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
        let consumed = if FRESH {
            end.wire_len().get() as usize
        } else {
            0
        };
        let exchange = message.exchange;
        let life = &mut *self.life;
        let request = Borrow::<line::Request<O::Wire>>::borrow(origin.head());
        let denied = 'head: {
            {
                let mut proof = life.body(exchange);
                credit::Mutation::Head.record(&mut proof);
                if <<R::Request as Schema>::Query as query::Fields<R::Request>>::parse_line(
                    &mut fields,
                    request,
                )
                .is_err()
                {
                    break 'head Rejection::Close(canned::BAD_REQUEST);
                }
            }
            let parsed = match unsafe { origin.borrowed(end.wire_len(), layout, params, fields) } {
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
                let (Some(host), Ok(target)) = (host, str::from_utf8(request.target())) else {
                    break 'open Rejection::Failed(wire::Failure::BadRequest);
                };
                let Ok(host) = str::from_utf8(host) else {
                    break 'open Rejection::Failed(wire::Failure::BadRequest);
                };
                if let Err(error) = handler.opening(server::Opening {
                    authority: host,
                    target,
                    // SAFETY: both spans belong to the bound head which owns these bytes.
                    origin: unsafe { header(bytes, site) },
                    cookie: unsafe { header(bytes, cookie) },
                }) {
                    handler.failed(error);
                    break 'open Rejection::Close(fixed::Body::new(server::Response::FORBIDDEN));
                }
                let raw = Machine::new(D::construct(raw));
                drop(parsed);
                let (input, source) = origin.into_parts();
                return unsafe {
                    upgrade::stage::<true, true, D, ID, W, L, _>(
                        self, message, input, consumed, source, raw, native,
                    )
                };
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
    /// State is the original live request, with no outstanding selected-field owners.
    pub unsafe fn pause_head<'out, 'n, 'w, W, B, K, M, L, R: Request>(
        &mut self,
        state: *const R,
        input: &mut crate::Cursor<'_, '_>,
        mut native: Empty<'out, 'n, 'w, 'd, ID, W, B, K, M>,
        life: &mut L,
    ) -> Completion
    where
        'd: 'n + 'w,
        W: Spec + 'd,
        B: data::raw::Payload<'d>,
        fixed::Body<'d>: mem::raw::Convert<B>,
        K: Copy + Default + 'd,
        M: exec::Mode,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, Response = C, TransportTag = K>,
    {
        input.consume_max(usize::MAX);
        native.get_mut().truncate(self.writer.checkpoint);
        self.progress.head = deadline::Head::Pending;
        unsafe { self.idle(state, input, native, life) }
    }

    /// # Safety
    /// State is the original live request, with no outstanding selected-field owners.
    pub unsafe fn reject_line<'out, 'n, 'w, W, B, K, M, L, R: Request>(
        &mut self,
        state: *mut R,
        input: &mut crate::Cursor<'_, '_>,
        reason: Rejection<'d>,
        native: Empty<'out, 'n, 'w, 'd, ID, W, B, K, M>,
        life: &mut L,
    ) -> Completion
    where
        'd: 'n + 'w,
        W: Spec + 'd,
        B: data::raw::Payload<'d>,
        fixed::Body<'d>: mem::raw::Convert<B>,
        K: Copy + Default + 'd,
        M: exec::Mode,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, Response = C, TransportTag = K>,
    {
        let exchange = life.open(&mut self.writer.output.session, self.id);
        unsafe {
            session::raw::RequestScope::new(state, self, life).reject(
                input,
                exchange,
                (),
                reason,
                native,
            )
        }
    }

    /// # Safety
    /// State, input and source belong to this rejected head on the current turn.
    pub unsafe fn reject_head<'out, 'n, 'w, W, F, M, L, E, Cause, Source>(
        &mut self,
        state: *const impl Request,
        input: &mut crate::Cursor<'_, '_>,
        life: &mut L,
        source: Source,
        error: head::Error<E, Cause>,
        mut native: Empty<'out, 'n, 'w, 'd, ID, W, Content<'d, F>, L::TransportTag, M>,
    ) -> Completion
    where
        'd: 'n + 'w,
        W: Spec + 'd,
        F: data::raw::Payload<'d>,
        M: exec::Mode,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, Response = C, TransportTag: 'd>,
        wire::Failure: From<Cause>,
    {
        let exchange = life.open(&mut self.writer.output.session, self.id);
        reject::<_, L, true>(life, exchange, error.into(), &mut self.writer.output.reason);
        drop(source);
        self.writer.rewind(&mut native);
        unsafe { self.idle(state, input, native, life) }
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

    pub fn complete<'out, 'n, 'w, W, B, K, M, const MEASURED: bool, L>(
        &mut self,
        input: &mut crate::Cursor<'_, '_>,
        native: Full<'out, 'n, 'w, 'd, ID, W, B, K, M, MEASURED>,
        life: &mut L,
    ) -> Completion
    where
        'd: 'n + 'w,
        W: Spec + 'd,
        B: data::raw::Payload<'d>,
        K: Copy + Default + 'd,
        M: exec::Mode,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, Response = C, TransportTag = K>,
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

    /// # Safety
    /// State is the original live request, with no outstanding selected-field owners.
    pub unsafe fn idle<'out, 'n, 'w, W, B, K, M, L, R: Request>(
        &mut self,
        state: *const R,
        input: &mut crate::Cursor<'_, '_>,
        native: Empty<'out, 'n, 'w, 'd, ID, W, B, K, M>,
        life: &mut L,
    ) -> Completion
    where
        'd: 'n + 'w,
        W: Spec + 'd,
        B: data::raw::Payload<'d>,
        fixed::Body<'d>: mem::raw::Convert<B>,
        K: Copy + Default + 'd,
        M: exec::Mode,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, Response = C, TransportTag = K>,
    {
        self.settle(input, None)?;
        if self.writer.output.reason.is_some() {
            return self
                .writer
                .finish_fixed(native, fixed::Body::new(&[]), life, self.id);
        }
        let flow = if self.writer.output.active.is_active() {
            self.writer.connection = Connection::KeepAlive;
            Flow::Admitted
        } else {
            Flow::Continue
        };
        if unsafe { &*state }.has_work() && self.writer.checkpoint == 0 {
            write::raw::Output::finish_wake(native, self.writer.connection.into());
        } else {
            write::raw::Output::finish(native, self.writer.connection.into());
        }
        Ok(Ok(flow))
    }

    pub fn interim<'out, 'n, 'w, W, B, K, M, L>(
        &mut self,
        input: &mut crate::Cursor<'_, '_>,
        native: Empty<'out, 'n, 'w, 'd, ID, W, B, K, M>,
        life: &mut L,
    ) -> Completion
    where
        'd: 'n + 'w,
        W: Spec + 'd,
        B: data::raw::Payload<'d>,
        fixed::Body<'d>: mem::raw::Convert<B>,
        K: Copy + Default + 'd,
        M: exec::Mode,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, Response = C, TransportTag = K>,
    {
        self.settle(input, None)?;
        self.writer
            .finish_fixed(native, crate::CONTINUE_100, life, self.id)
    }

    pub fn flush<'out, 'n, 'w, W, B, K, M>(
        &mut self,
        input: &mut crate::Cursor<'_, '_>,
        native: Empty<'out, 'n, 'w, 'd, ID, W, B, K, M>,
    ) -> Completion
    where
        'd: 'n + 'w,
        W: Spec + 'd,
        B: data::raw::Payload<'d>,
        K: Copy + 'd,
        M: exec::Mode,
    {
        self.settle(input, None)?;
        write::raw::Output::finish(native, self.writer.connection.into());
        Ok(Ok(Flow::Continue))
    }

    pub fn stream<'out, 'n, 'w, W, B, K, M>(
        &mut self,
        input: &mut crate::Cursor<'_, '_>,
        native: Empty<'out, 'n, 'w, 'd, ID, W, B, K, M>,
    ) -> Completion
    where
        'd: 'n + 'w,
        W: Spec + 'd,
        B: data::raw::Payload<'d>,
        K: Copy + 'd,
        M: exec::Mode,
    {
        self.settle(input, None)?;
        let flow = if self.writer.output.reason.is_none() {
            self.writer.connection = Connection::KeepAlive;
            Flow::Admitted
        } else {
            Flow::Continue
        };
        write::raw::Output::finish(native, self.writer.connection.into());
        Ok(Ok(flow))
    }

    pub fn switched<'out, 'n, 'w, W, B, K, M>(
        &mut self,
        input: &mut crate::Cursor<'_, '_>,
        native: Empty<'out, 'n, 'w, 'd, ID, W, B, K, M>,
        staged: Result<T::Staged, pump::Reject>,
    ) -> Completion
    where
        'd: 'n + 'w,
        W: Spec + 'd,
        B: data::raw::Payload<'d>,
        K: Copy + 'd,
        M: exec::Mode,
    {
        let staged = match staged {
            Ok(staged) => staged,
            Err(error) => {
                input.clear();
                self.writer.output.connection = self.writer.connection;
                return Err(error);
            }
        };
        self.settle(input, Some(staged))?;
        write::raw::Output::finish(native, self.writer.connection.into());
        Ok(Ok(Flow::Continue))
    }
}
