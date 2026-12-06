use core::{iter, ops::ControlFlow, task::Poll};

use crate::block::{Initial, Response};
use o3::{
    buffer::{self, hold, resident, storage},
    mem::slot,
};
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

pub(super) fn retain<'a, 'd, S: hold::raw::Retain<'d>>(
    view: buffer::View<'_, S>,
    budget: &resident::Budget<'d>,
    mut place: slot::raw::Vacant<'a, storage::Shared<resident::State<'d>>>,
) -> Result<slot::Occupied<'a, storage::Shared<resident::State<'d>>>, hold::Error> {
    if crate::INGRESS_RETENTION.can_share(view.len(), &view) {
        S::try_retain(view, budget, place.get_mut())?;
    } else {
        S::try_copy(view, budget, place.get_mut())?;
    }
    // SAFETY: each successful initializer wrote this exact exclusive slot.
    Ok(unsafe { place.assume_init() })
}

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
    pub fn hold<'a, S: hold::raw::Retain<'d>>(
        &self,
        view: buffer::View<'_, S>,
        budget: &resident::Budget<'d>,
        place: slot::raw::Vacant<'a, storage::Shared<resident::State<'d>>>,
    ) -> Result<slot::Occupied<'a, storage::Shared<resident::State<'d>>>, hold::Error> {
        retain(view, budget, place)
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
            state,
            egress,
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
            state,
            egress,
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

    pub fn ingest(&mut self, bytes: &[u8]) -> Result<Poll<()>, conn::Error> {
        let bytes = if !self.conn.has_event()
            && self.conn.ingress.headers.pending().is_some()
            && self.conn.ingress.input.bytes.is_empty()
        {
            if let Err(error) = prepare(
                &mut self.conn.state,
                &mut self.conn.egress,
                &mut self.conn.ingress.decoder_blocked,
            ) {
                return match self.conn.ingress.input.append(bytes) {
                    Ok(()) => Err(error),
                    Err(input::Append::Full(full)) => Err(full.reject()),
                    Err(input::Append::Copy(error)) => Err(error.into()),
                };
            }
            let max = self.conn.state.local.max_frame_size;
            let result = chain::try_feed::<R, F, C, A, _>(
                &self.conn.ingress.input,
                &mut self.conn.ingress.headers,
                max,
                bytes,
            );
            match result {
                Ok(chain::Feed::Consumed) => {
                    self.conn.ingress.decoder_blocked = false;
                    return Ok(Poll::Ready(()));
                }
                Err(error) => {
                    return finish(
                        &mut self.conn.egress,
                        &mut self.conn.ingress.decoder_blocked,
                        Err(error),
                    );
                }
                Ok(chain::Feed::Pending(bytes)) => bytes,
            }
        } else {
            bytes
        };
        match self.conn.ingress.input.append(bytes) {
            Ok(()) => {}
            Err(input::Append::Full(full)) => self.flush_with(full)?,
            Err(input::Append::Copy(error)) => {
                return Err(error.into());
            }
        }
        self.resume()
    }

    pub fn ingest_owned(&mut self, bytes: C) -> Result<Poll<()>, conn::Error> {
        let bytes = if !self.conn.has_event()
            && self.conn.ingress.headers.pending().is_some()
            && self.conn.ingress.input.bytes.is_empty()
        {
            if let Err(error) = prepare(
                &mut self.conn.state,
                &mut self.conn.egress,
                &mut self.conn.ingress.decoder_blocked,
            ) {
                return match self.conn.ingress.input.push(bytes) {
                    Ok(()) => Err(error),
                    Err(full) => Err(full.reject()),
                };
            }
            let max = self.conn.state.local.max_frame_size;
            let result = chain::try_feed::<R, F, C, A, _>(
                &self.conn.ingress.input,
                &mut self.conn.ingress.headers,
                max,
                bytes,
            );
            match result {
                Ok(chain::Feed::Consumed) => {
                    self.conn.ingress.decoder_blocked = false;
                    return Ok(Poll::Ready(()));
                }
                Err(error) => {
                    return finish(
                        &mut self.conn.egress,
                        &mut self.conn.ingress.decoder_blocked,
                        Err(error),
                    );
                }
                Ok(chain::Feed::Pending(bytes)) => bytes,
            }
        } else {
            bytes
        };
        if let Err(full) = self.conn.ingress.input.push(bytes) {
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
            state,
            egress,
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
            state,
            egress,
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
            state,
            egress,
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
