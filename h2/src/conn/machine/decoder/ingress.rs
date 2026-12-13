use core::{iter, ops::ControlFlow, task::Poll};

use crate::block::{Initial, Plan, Response};
use dope::manifold::network::wire::{self, receive::scoped};
use o3::buffer::{hold, resident, segments, storage};
use sark_core::http::field::metadata::section::rules;
use sark_core::life::session;

use crate::{
    conn,
    conn::{
        event, ingress,
        ingress::{header, input},
        machine,
        machine::decoder::{Complete, admit, chain, control, finish, frames, prepare, scope},
    },
    frame::{self, layout, numbers},
};

#[repr(transparent)]
pub struct Ingress<
    'a,
    'd,
    R: Initial,
    F: rules::Policy = rules::RetainRaw,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>> = storage::Shared,
    A: rules::Push = rules::RejectPush,
    E: event::Evidence = event::Retirement,
    P = resident::Any,
> {
    pub(in crate::conn::machine) conn: &'a mut machine::Connection<'d, R, F, C, A, E, P>,
}

const _: () = {
    use core::mem::{align_of, size_of};

    assert!(size_of::<Ingress<'static, 'static, Response>>() == size_of::<usize>());
    assert!(align_of::<Ingress<'static, 'static, Response>>() == align_of::<usize>());
};

impl<'d, R, F, A, E, P> Ingress<'_, 'd, R, F, storage::Shared<resident::State<'d>>, A, E, P>
where
    R: Initial,
    F: rules::Policy,
    A: rules::Push,
    E: event::Evidence,
{
    pub(crate) fn root(
        &self,
    ) -> &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>> {
        self.conn.ingress.input.root()
    }

    pub fn bind(&mut self, budget: resident::Budget<'d, P>)
    where
        P: resident::Payer,
    {
        self.conn.ingress.input.retention = hold::Retention::bound(budget.any());
    }

    pub fn borrow_scope<S: hold::raw::Retain<'d, Payer = resident::Any>>(
        &mut self,
        source: &S,
        consumed: &mut usize,
    ) -> Result<Poll<()>, conn::Error> {
        *consumed = 0;
        let budget = self
            .conn
            .ingress
            .input
            .retention
            .budget()
            .map_err(conn::Error::Authority)?;
        self.read(source, &budget, consumed)
    }

    fn read<S: hold::raw::Retain<'d>>(
        &mut self,
        source: &S,
        budget: &resident::Budget<'d, S::Payer>,
        consumed: &mut usize,
    ) -> Result<Poll<()>, conn::Error> {
        let machine::Connection {
            ingress,
            protocol: machine::Protocol { state, egress },
            ..
        } = &mut *self.conn;
        let ingress::Ingress {
            input,
            headers,
            event,
            decoder_blocked: blocked,
        } = ingress;
        let Some(event) = event.vacant() else {
            return Ok(Poll::Ready(()));
        };
        prepare(state, egress, blocked)?;
        let result = scope::<R, F, A, E, S>(
            input,
            headers,
            state,
            egress,
            event,
            (source, budget),
            consumed,
        );
        finish(egress, blocked, result)
    }
}

impl<'d, F: rules::Policy, E: event::Evidence>
    Ingress<'_, 'd, Plan, F, storage::Shared<resident::State<'d>>, rules::RejectPush, E>
{
    pub(crate) fn borrow_head<'w, W: wire::Spec + 'w, P: resident::Payer + 'w>(
        &mut self,
        head: &scoped::Head<'_, 'w, 'd, W, P>,
        consumed: &mut usize,
    ) -> Result<Poll<()>, conn::Error>
    where
        'd: 'w,
    {
        *consumed = 0;
        self.read(head.input(), head.budget(), consumed)
    }

    pub(crate) fn cancel(
        &mut self,
        key: crate::Key,
        error: numbers::ErrorCode,
    ) -> Option<event::Retirement> {
        self.discard(key);
        self.conn.egress().retire(key, error)
    }
}

impl<'d, R, F, C, A, E, P> Ingress<'_, 'd, R, F, C, A, E, P>
where
    R: Initial,
    F: rules::Policy,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    pub(in crate::conn::machine) fn discard(&mut self, key: crate::Key) {
        if let Some(event) = self.conn.next_event()
            && matches!(
                event.get(),
                event::Event::Head { stream_id: id, .. }
                    | event::Event::Trailers { stream_id: id, .. }
                    | event::Event::Data { stream_id: id, .. }
                    | event::Event::StreamReset { stream_id: id, .. }
                    if *id == key
            )
        {
            event.discard();
        }
    }

    pub fn borrow(&mut self, bytes: &mut &[u8]) -> Result<Poll<()>, conn::Error> {
        let machine::Connection {
            ingress,
            protocol: machine::Protocol { state, egress },
            ..
        } = &mut *self.conn;
        let ingress::Ingress {
            input,
            headers,
            event,
            decoder_blocked: blocked,
        } = ingress;
        let Some(event) = event.vacant() else {
            return Ok(Poll::Ready(()));
        };
        prepare(state, egress, blocked)?;
        if !input.is_ready() || !input.bytes.is_empty() || headers.pending().is_some() {
            return Ok(Poll::Pending);
        }
        let Some((wire, payload)) = bytes.split_first_chunk::<{ frame::HEADER_LEN }>() else {
            return Ok(Poll::Pending);
        };
        let Some((header, payload, tail)) =
            layout::Header::plain_block(wire, payload, state.local.max_frame_size)
        else {
            return Ok(Poll::Pending);
        };
        let stream = header.try_stream().map_err(conn::Error::ParseError)?;
        let mut consumed = 0;
        let result = admit::handle::<R, F, C, A, E>(
            header::Input::Borrowed(payload, &mut consumed),
            headers,
            state,
            egress,
            event,
            stream,
            (header.boundary(), Complete),
        );
        if consumed != 0 {
            *bytes = tail;
        }
        finish(egress, blocked, result.and(Ok(Poll::Ready(()))))
    }

    pub fn ingest<const OWNED: bool, T: admit::Source<C, OWNED>>(
        &mut self,
        source: T,
    ) -> Result<Poll<()>, conn::Error> {
        let bytes = source.into_data();
        let ingress = &mut self.conn.ingress;
        let machine::Protocol { state, egress } = &mut self.conn.protocol;
        let input = &mut ingress.input;
        'direct: {
            if ingress.event.get().is_some() {
                break 'direct;
            }
            let Some(head) = ingress.headers.pending() else {
                break 'direct;
            };
            if !input.bytes.is_empty() {
                break 'direct;
            }
            if let Err(error) = prepare(state, egress, &mut ingress.decoder_blocked) {
                let bytes = T::try_own(bytes, &input.retention)?;
                input.push(bytes).map_err(input::Full::reject)?;
                return Err(error);
            }
            let fed =
                ingress
                    .headers
                    .feed_direct::<A>(head, state.local.max_frame_size, bytes.as_ref());
            if matches!(fed, Ok(None)) {
                break 'direct;
            }
            drop(bytes);
            if let Err(error) = fed {
                return finish(egress, &mut ingress.decoder_blocked, Err(error));
            }
            ingress.decoder_blocked = false;
            return Ok(Poll::Ready(()));
        }
        let bytes = T::try_own(bytes, &input.retention)?;
        if let Err(full) = input.push(bytes) {
            self.flush_with(full)?;
        }
        self.resume()
    }

    pub fn ingest_from<I: Iterator<Item = C>>(
        &mut self,
        source: &mut I,
    ) -> Result<Poll<()>, conn::Error> {
        let machine::Connection {
            ingress,
            protocol: machine::Protocol { state, egress },
            ..
        } = &mut *self.conn;
        let ingress::Ingress {
            input,
            headers,
            event,
            decoder_blocked: blocked,
        } = ingress;
        prepare(state, egress, blocked)?;
        let Some(event) = event.vacant() else {
            return Ok(Poll::Ready(()));
        };
        let result = frames::step::<R, F, C, A, E>(input, headers, state, egress, event, source)
            .map(|result| match result {
                ControlFlow::Continue(()) => Poll::Ready(()),
                ControlFlow::Break(_) => Poll::Pending,
            });
        finish(egress, blocked, result)
    }

    pub fn resume(&mut self) -> Result<Poll<()>, conn::Error> {
        self.ingest_from(&mut iter::empty())
    }

    /// While delivery waits, keep the next stream event in place and process connection controls.
    /// Ready accepts more input; Pending waits for the parked event's consumer.
    pub fn controls(
        &mut self,
        source: &mut impl Iterator<Item = C>,
    ) -> Result<Poll<()>, conn::Error> {
        loop {
            if self.ingest_from(source)?.is_pending() {
                return Ok(Poll::Ready(()));
            }
            let Some(incoming) = self.conn.next_event() else {
                continue;
            };
            match incoming.get() {
                event::Event::Ping { .. }
                | event::Event::PrefaceComplete
                | event::Event::SettingsAck
                | event::Event::SettingsApplied => {
                    incoming.discard();
                }
                _ => break,
            }
        }
        let machine::Connection {
            ingress,
            protocol: machine::Protocol { state, egress },
            ..
        } = &mut *self.conn;
        let result = control::progress(
            &mut ingress.input,
            &mut ingress.headers,
            state,
            egress,
            source,
        );
        finish(egress, &mut ingress.decoder_blocked, result)
    }

    fn flush_with(&mut self, full: input::Full<C>) -> Result<(), conn::Error> {
        let (bytes, error) = full.into_parts();
        let machine::Connection {
            ingress,
            protocol: machine::Protocol { state, egress },
            ..
        } = &mut *self.conn;
        let ingress::Ingress {
            input,
            headers,
            event,
            decoder_blocked: blocked,
        } = ingress;
        prepare(state, egress, blocked)?;
        let Some(head) = headers.pending() else {
            return Err(error);
        };
        if let Some(event) = event.vacant() {
            let _ = chain::run::<R, F, C, A, E>(
                input,
                headers,
                state,
                egress,
                event,
                head,
                &mut iter::empty(),
            )?;
        }
        input.push(bytes).map_err(input::Full::reject)
    }
}
