use core::{iter, ops::ControlFlow, task::Poll};

use crate::block::{Initial, Response};
use o3::buffer::{hold, resident, segments, storage};
use sark_core::{life::session, manifold::stream::Boundary};
use sark_http::field::metadata::section::rules;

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
> {
    pub(in crate::conn::machine) conn: &'a mut machine::Connection<'d, R, F, C, A, E>,
}

const _: () = {
    use core::mem::{align_of, size_of};

    assert!(size_of::<Ingress<'static, 'static, Response>>() == size_of::<usize>());
    assert!(align_of::<Ingress<'static, 'static, Response>>() == align_of::<usize>());
};

impl<'d, R, F, A, E> Ingress<'_, 'd, R, F, storage::Shared<resident::State<'d>>, A, E>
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

    pub fn try_bind(&mut self, budget: resident::Budget<'d>) -> Result<(), conn::Error> {
        self.conn
            .ingress
            .input
            .retention
            .try_bind(budget)
            .map_err(conn::Error::Authority)
    }

    /// # Safety
    /// This connection was bound to this source's budget and remains that original root.
    /// The source and budget retain their admitted owners throughout this call.
    pub unsafe fn borrow_scope<S: hold::raw::Retain<'d>>(
        &mut self,
        source: &S,
        budget: &resident::Budget<'d>,
        consumed: &mut usize,
    ) -> Result<Poll<()>, conn::Error> {
        *consumed = 0;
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

impl<'d, R, F, C, A, E> Ingress<'_, 'd, R, F, C, A, E>
where
    R: Initial,
    F: rules::Policy,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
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
        {
            if !input.is_ready() || !input.bytes.is_empty() || headers.pending().is_some() {
                return Ok(Poll::Pending);
            }
            let Some((wire, payload)) = bytes.split_first_chunk::<{ frame::HEADER_LEN }>() else {
                return Ok(Poll::Pending);
            };
            if wire[3] != numbers::Type::Headers as u8
                || wire[4] & (numbers::Flags::PADDED | numbers::Flags::PRIORITY) != 0
                || wire[4] & numbers::Flags::END_HEADERS == 0
            {
                return Ok(Poll::Pending);
            }
            let header = layout::Header::read(wire).map_err(|error| {
                conn::Error::ParseError(numbers::ParseError::BadType(error.actual))
            })?;
            if header.length.into_u32() > state.local.max_frame_size.into_u32() {
                return Ok(Poll::Pending);
            }
            let Some((payload, tail)) = payload.split_at_checked(header.length.into_usize()) else {
                return Ok(Poll::Pending);
            };
            let stream = header.try_stream().map_err(conn::Error::ParseError)?;
            let boundary = if header.flags.contains(numbers::Flags::END_STREAM) {
                Boundary::End
            } else {
                Boundary::More
            };
            let mut consumed = 0;
            let result = admit::handle::<R, F, C, A, E>(
                header::Input::Borrowed(payload, &mut consumed),
                headers,
                state,
                egress,
                event,
                stream,
                (boundary, Complete),
            );
            if consumed != 0 {
                *bytes = tail;
            }
            finish(egress, blocked, result.and(Ok(Poll::Ready(()))))
        }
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
            if matches!(fed, Ok(false)) {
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
        if headers.pending().is_none() {
            return Err(error);
        }
        if let Some(event) = event.vacant() {
            let max = state.local.max_frame_size;
            let _ = chain::run::<R, F, C, A, E>(
                input,
                headers,
                state,
                egress,
                event,
                max,
                &mut iter::empty(),
            )?;
        }
        input.push(bytes).map_err(input::Full::reject)
    }
}
