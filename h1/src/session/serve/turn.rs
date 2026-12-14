use crate::{
    pump,
    server::deadline,
    session::{
        self, BodySlot, Completion, Flow, Request, Slot, output, publish, reject, request::Pending,
        serve, upgrade::entry,
    },
    switch,
    wire::{
        self, InputError,
        head::Connection,
        parsing::{Reason, Rejection},
        response,
    },
};
use core::{borrow::Borrow, str};
use dope::{
    core::driver::route::Identity,
    manifold::network::{
        listener::conn::{self, write},
        wire::Spec,
    },
};
use o3::buffer::{resident::bound, storage, write::consume::Consume as _};
use sark_core::{
    body::{admit, credit, flow},
    http::{
        field::date,
        h1::{field::expect, head::line},
        payload::fixed,
    },
    life::{exchange, sequence},
    manifold::duplex::{self, machine::Machine},
    request::{self, Read, Wire, span::Span},
    route::{Project, Schema, field::query},
};
use sark_ws::server;

pub struct Turn<'a, 'd, A, S, T: switch::Engine<'d>, C, K> {
    pub stamp: &'a date::Stamp,
    pub id: K,
    pub receive: &'a mut serve::Receive,
    pub writer: session::Writer<'a, 'd, A, S, C>,
    pub transitions: &'a mut T,
    pub(in crate::session) tail: &'a mut pump::Tail<T::Staged>,
    pub(in crate::session) origin: usize,
    pub progress: deadline::Progress,
}

impl<'d, A: output::Activity, S, T: switch::Engine<'d>, C: Default, ID: Identity, L>
    serve::RequestScope<'_, Turn<'_, 'd, A, S, T, C, conn::Id<'d, ID>>, L>
{
    pub fn reject<'step, 'turn, 'a, 'w, W, D, Source>(
        self,
        input: &mut crate::Cursor<'_, '_>,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        source: Source,
        reason: Rejection<'d>,
        native: session::Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>,
    ) -> session::Step<'turn, 'd, session::Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>>
    where
        W: Spec + 'd,
        D: session::Dispatch<'d, ID, W, L, Activity = A, Switch = T>,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, Response = C, TransportTag: 'd>,
    {
        self.turn
            .denied::<true, _, _, _, _>(input, self.life, exchange, source, reason, native)
    }

    pub(super) fn await_body<'step, 'turn, 'a, 'w, W, D, Source>(
        self,
        (input, source): (&mut crate::Cursor<'_, '_>, Source),
        expect: expect::Decision,
        pending: bool,
        native: session::Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>,
    ) -> session::Step<'turn, 'd, session::Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>>
    where
        W: Spec + 'd,
        D: session::Dispatch<'d, ID, W, L, Activity = A, Switch = T>,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, Response = C, TransportTag: 'd>,
    {
        drop(source);
        input.consume_max(usize::MAX);
        let turn = self.turn;
        turn.writer.capture = Default::default();
        if expect.is_continue() {
            let native = native.0;
            if let Err(error) = turn.settle(input, None) {
                drop(native);
                return session::Step::Break(Err(error));
            }
            let sent = turn.writer.finish_fixed(
                native,
                crate::CONTINUE_100,
                self.life,
                turn.id,
                turn.writer.connection,
            );
            session::Step::Break(Ok(sent.map(|()| Flow::Continue)))
        } else {
            native.idle(turn, pending, input, self.life, None)
        }
    }

    pub fn upgrade<
        'step,
        'turn,
        'a,
        'w,
        'input,
        'cursor: 'input,
        'fresh: 'input,
        'env,
        const FAMILY: usize,
        B,
        D,
        R,
        State,
        W,
        O,
    >(
        self,
        parsed: serve::Parsed<
            '_,
            O,
            <R::Request as request::Fields>::RawHeaders,
            <R::Request as Schema>::RawParams,
        >,
        message: serve::Message<conn::Id<'d, ID>, ()>,
        protocol: ([u8; 28], Option<Span>, Option<Span>),
        app: &'env State,
        mut native: session::Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>,
    ) -> session::Step<'turn, 'd, session::Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>>
    where
        'd: 'env,
        W: Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, Response = C, TransportTag: 'd>,
        R: server::Upgrade<'env, State>,
        D: session::Dispatch<'d, ID, W, L, Activity = A, Switch = T>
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
                &'value mut <<R::Request as Schema>::Body as flow::Buffer<'d>>::Ready<'frame>,
            >,
        <R::Request as Schema>::Head: Read<R::Request>,
        B: query::Plan<0, Request = R::Request>,
        O: serve::ReadHead<'input, 'cursor, 'fresh, B, Wire>,
        O::Head: Borrow<line::Request<O::Wire>>,
    {
        use server::app::Sink;

        let serve::Parsed {
            origin,
            end,
            fields,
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
            let parsed = match origin.borrowed(end.wire_len(), layout, params, fields.raw) {
                Ok(parsed) => parsed,
                Err(error) => break 'head Rejection::Failed(error),
            };
            let (bytes, host) = parsed.owner().wire();
            let (accept, site, cookie) = protocol;
            let fields = match storage::raw::Select::try_new(
                bytes,
                [site.map(Span::slot), cookie.map(Span::slot)],
            ) {
                Ok(fields) => fields,
                Err(error) => {
                    break 'head Rejection::Failed(wire::Failure::Input(InputError::Range(
                        error.discard(),
                    )));
                }
            };
            let empty = match <<R::Request as Schema>::Body as flow::Buffer<'d>>::INTAKE.retention()
            {
                admit::Retention::Retained => bytes.split_at(bytes.len()).1,
                admit::Retention::Discarded => &[],
            };
            let parsed = <<R::Request as Schema>::Head as Read<R::Request>>::project(parsed);
            let denied = 'open: {
                let raw = {
                    let mut ready =
                        <<R::Request as Schema>::Body as flow::Buffer<'d>>::empty_at(empty);
                    match R::try_open::<&[u8], _, ()>(&parsed, &mut ready, app) {
                        Ok(raw) => raw,
                        Err(error) => break 'open Rejection::Failed(wire::Failure::Route(error)),
                    }
                };
                let handler = raw.handler();
                if let Err(error) =
                    server::Response::upgrade_into(native.0.get_mut().header(), &accept)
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
                        origin: fields.get::<0>(),
                        cookie: fields.get::<1>(),
                    }) {
                        handler.failed(error);
                        break 'written Rejection::Close(Reason::application(fixed::Body::new(
                            server::Response::FORBIDDEN,
                        )));
                    }
                    let raw = Machine::new(D::construct(raw));
                    drop(parsed);
                    let (input, source) = origin.into_parts();
                    drop(source);
                    return session::Step::Break(entry::stage::<true, true, D, ID, W, L>(
                        self,
                        message,
                        input.try_prefix(consumed),
                        raw,
                        native.0,
                    ));
                };
                native.0.get_mut().truncate(self.turn.writer.checkpoint);
                denied
            };
            drop(parsed);
            let (input, source) = origin.into_parts();
            drop(source);
            return self.reject(input, exchange, (), denied, native);
        };
        let (input, source) = origin.into_parts();
        self.reject(input, exchange, source, denied, native)
    }
}

impl<'d, A: output::Activity, S, T: switch::Engine<'d>, C: Default, ID: Identity>
    Turn<'_, 'd, A, S, T, C, conn::Id<'d, ID>>
{
    pub fn reject<'step, 'turn, 'a, 'w, W, L, D, Source>(
        &mut self,
        input: &mut crate::Cursor<'_, '_>,
        life: &mut L,
        source: Source,
        reason: impl Into<Rejection<'d>>,
        native: session::Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>,
    ) -> session::Step<'turn, 'd, session::Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>>
    where
        W: Spec + 'd,
        D: session::Dispatch<'d, ID, W, L, Activity = A, Switch = T>,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, Response = C, TransportTag: 'd>,
    {
        let exchange = life.open(&mut self.writer.output.session, self.id);
        self.denied::<true, _, _, _, _>(input, life, exchange, source, reason.into(), native)
    }

    pub(in crate::session) fn denied<'step, 'turn, 'a, 'w, const HEAD: bool, W, L, D, Source>(
        &mut self,
        input: &mut crate::Cursor<'_, '_>,
        life: &mut L,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        source: Source,
        reason: Rejection<'d>,
        native: session::Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>,
    ) -> session::Step<'turn, 'd, session::Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>>
    where
        W: Spec + 'd,
        D: session::Dispatch<'d, ID, W, L, Activity = A, Switch = T>,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, Response = C, TransportTag: 'd>,
    {
        self.writer.output.reason = Some(reject::<_, L, HEAD>(life, exchange, reason));
        drop(source);
        self.writer.capture = Default::default();
        native.idle(self, None, input, life, None)
    }

    pub(in crate::session) fn settle(
        &mut self,
        input: &mut crate::Cursor<'_, '_>,
        staged: Option<T::Staged>,
    ) -> Result<(), pump::Reject> {
        *self.tail = crate::settle(
            input,
            staged,
            self.origin,
            matches!(self.writer.connection, Connection::Close)
                || self.writer.output.reason.is_some(),
        )?;
        self.writer.output.connection = self.writer.connection;
        Ok(())
    }

    pub fn complete<'turn, X, G, L, const COUNT: usize>(
        &mut self,
        input: &mut crate::Cursor<'_, '_>,
        native: BodySlot<'_, 'turn, '_, '_, 'd, X, G, COUNT>,
        life: &mut L,
    ) -> Completion<'turn, 'd>
    where
        X: conn::Spec<'d, Id = ID, Tag: Default + 'd>,
        G: bound::Bound,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, Response = C, TransportTag = X::Tag>,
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

    pub(in crate::session) fn idle<'turn, X, G, L, R: Request>(
        &mut self,
        pending: impl Pending<R>,
        input: &mut crate::Cursor<'_, '_>,
        native: Slot<'_, 'turn, '_, '_, 'd, X, G>,
        life: &mut L,
        started: Option<super::Started>,
    ) -> Completion<'turn, 'd>
    where
        X: conn::Spec<'d, Id = ID, Tag: Default + 'd>,
        G: bound::Bound,
        &'d [u8]: Into<X::Body>,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, Response = C, TransportTag = X::Tag>,
    {
        self.settle(input, None)?;
        if let Some(reason) = self.writer.output.reason {
            if native.written().get() != 0 {
                drop(write::Turn::finish(native, self.writer.connection.into()));
                return Ok(Ok(Flow::Continue));
            }
            self.writer.output.reason = None;
            self.writer.output.connection = Connection::Close;
            let sent =
                self.writer
                    .finish_fixed(native, reason.body, life, self.id, Connection::KeepAlive);
            return Ok(sent.map(|()| Flow::CloseAfter(reason.cause)));
        }
        let active = started.is_some() || self.writer.output.active.is_active();
        if active {
            self.writer.connection = Connection::KeepAlive;
        }
        let end = self.writer.connection.into();
        let work = if self.writer.checkpoint == 0 && pending.has_work() {
            write::Turn::finish_wake(native, end);
            None
        } else {
            write::Turn::finish(native, end)
        };
        Ok(Ok(if active {
            Flow::Admitted(if started.is_some() { work } else { None })
        } else {
            Flow::Continue
        }))
    }

    pub(in crate::session) fn finish<'turn, X, G>(
        &mut self,
        input: &mut crate::Cursor<'_, '_>,
        native: Slot<'_, 'turn, '_, '_, 'd, X, G>,
        staged: Option<T::Staged>,
    ) -> Completion<'turn, 'd>
    where
        X: conn::Spec<'d, Id = ID, Tag: 'd>,
        G: bound::Bound,
    {
        self.settle(input, staged)?;
        let end = self.writer.connection.into();
        drop(write::Turn::finish(native, end));
        Ok(Ok(Flow::Continue))
    }

    pub fn stream<'turn, X, G>(
        &mut self,
        input: &mut crate::Cursor<'_, '_>,
        native: Slot<'_, 'turn, '_, '_, 'd, X, G>,
    ) -> Completion<'turn, 'd>
    where
        X: conn::Spec<'d, Id = ID, Tag: 'd>,
        G: bound::Bound,
    {
        self.settle(input, None)?;
        let flow = if self.writer.output.reason.is_none() {
            self.writer.connection = Connection::KeepAlive;
            Flow::Admitted(None)
        } else {
            Flow::Continue
        };
        let end = self.writer.connection.into();
        drop(write::Turn::finish(native, end));
        Ok(Ok(flow))
    }
}
