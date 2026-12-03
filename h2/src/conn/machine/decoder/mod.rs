use core::{iter, ops, ops::ControlFlow};

use o3::buffer::{self, hold, resident, storage, write::consume::Consume as _};
use sark_core::{
    life::session,
    manifold::stream::{Boundary, Section},
};
use sark_http::{
    field::metadata::{
        block,
        section::{
            rules,
            state::{
                Selected,
                decode::{Final, Head},
            },
        },
    },
    payload::response::Method,
};

use crate::{
    Endpoint, conn,
    conn::{
        config, event, ingress,
        ingress::{
            events, header, headers, input,
            input::{Refill, Source as _},
        },
        machine,
        machine::{ops::state, ready},
        outputs, registry,
        registry::history,
    },
    frame::{self, controls, layout, numbers, payload},
    stream,
};

mod settings;

struct Complete;

impl From<Complete> for frame::Block {
    fn from(_: Complete) -> Self {
        Self::End
    }
}

#[repr(transparent)]
pub struct Ingress<
    'a,
    'd,
    R: crate::Role,
    F: rules::Policy = rules::RetainRaw,
    C: session::Storage + Into<o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>> = storage::Shared,
    A: rules::Push = rules::RejectPush,
    E: event::Evidence = event::Retirement,
> {
    pub(in crate::conn::machine) conn: &'a mut machine::Connection<'d, R, F, C, A, E>,
}

const _: () = {
    use core::mem::{align_of, size_of};

    assert!(size_of::<Ingress<'static, 'static, crate::ClientRole>>() == size_of::<usize>());
    assert!(align_of::<Ingress<'static, 'static, crate::ClientRole>>() == align_of::<usize>());
};

enum Feed<T> {
    Consumed,
    Pending(T),
}

enum Opening<'s, 'h, R: crate::Role> {
    Open(registry::raw::Vacant<'s>, history::Peer<'h, R>),
    Refuse(history::Peer<'h, R>),
    Reset(numbers::ErrorCode),
}

/// Terminal disposition of one admitted header block.
///
/// Not `Copy`: the terminal arms must *move* the payload out of the admission flow so the
/// store borrow it holds ends before the removal mutates that same store.
enum Outcome<'a, 'd, P: rules::Policy, E: event::Evidence, R: crate::Role> {
    Done,
    Reset(
        stream::Key,
        numbers::ErrorCode,
        Option<header::Reset<'a, 'd, P, E, R>>,
    ),
}

enum Read {
    Refill(usize),
    Complete {
        range: ops::Range<usize>,
        total: usize,
        count: headers::Continuation,
        consumed: usize,
    },
}

impl<'d, R, F, A, E> Ingress<'_, 'd, R, F, storage::Shared<resident::State<'d>>, A, E>
where
    R: crate::Role,
    F: rules::Policy,
    A: rules::Push,
    E: event::Evidence,
{
    /// Binds the authority used to copy input and compact retained payload views.
    /// Rebinding the same domain succeeds; a different domain is rejected.
    /// Existing shared owners keep their original accounting.
    pub fn try_bind(&mut self, budget: resident::Budget<'d>) -> Result<(), conn::Error> {
        self.conn
            .ingress
            .input
            .retention
            .try_bind(budget)
            .map_err(conn::Error::Authority)
    }

    /// Decodes one exact receive scope, retaining complete DATA only at its
    /// final payload range. `consumed` is reset and records the committed prefix
    /// of this source, including commits made before a returned error.
    pub fn borrow_scope<S: buffer::hold::raw::Retain<'d>>(
        &mut self,
        source: &S,
        budget: &resident::Budget<'d>,
        consumed: &mut usize,
    ) -> Result<(), conn::Error> {
        *consumed = 0;
        self.try_bind(*budget)?;
        self.prepare()?;
        loop {
            if !self.conn.ingress.input.is_ready()
                || !self.conn.ingress.input.bytes.is_empty()
                || self.conn.ingress.headers.pending().is_some()
                || self.conn.is_blocked()
            {
                self.resume()?;
            }
            let mut bytes = &source.as_ref()[*consumed..];
            let before = bytes.len();
            let result = self.borrow(&mut bytes);
            *consumed += before - bytes.len();
            result?;
            if bytes.is_empty() {
                return Ok(());
            }
            let max = self.conn.state.local.max_frame_size;
            if self.conn.ingress.input.is_ready()
                && self.conn.ingress.input.bytes.is_empty()
                && self.conn.ingress.headers.pending().is_none()
                && let Some(wire) = bytes.first_chunk::<{ frame::HEADER_LEN }>()
            {
                if wire[3] == numbers::Type::Data as u8 {
                    let header = layout::Header::read(wire).map_err(|error| {
                        conn::Error::ParseError(numbers::ParseError::BadType(error.actual))
                    })?;
                    let total = frame::HEADER_LEN + header.length.into_usize();
                    if header.length.into_u32() <= max.into_u32() && bytes.len() >= total {
                        let result = {
                            let machine::Connection {
                                ingress,
                                egress,
                                state,
                                ..
                            } = &mut *self.conn;
                            match ingress.input.borrowed(source, budget, *consumed, consumed) {
                                Ok(mut input) => {
                                    state.receive(header, &mut input, &mut ingress.events, egress)
                                }
                                Err(error) => Err(error),
                            }
                        };
                        self.finish_drive(result)?;
                        continue;
                    }
                } else if wire[3] == numbers::Type::Settings as u8
                    && wire[4] & numbers::Flags::ACK != 0
                {
                    let header = layout::Header::read(wire).map_err(|error| {
                        conn::Error::ParseError(numbers::ParseError::BadType(error.actual))
                    })?;
                    if header.length == numbers::Length::ZERO && header.stream_id.is_zero() {
                        let result = self.acknowledge(header);
                        if result.is_ok() {
                            *consumed += frame::HEADER_LEN;
                        }
                        self.finish_drive(result)?;
                        continue;
                    }
                }
            }
            let count = self.conn.ingress.input.wire_prefix(bytes, max)?;
            let end = *consumed + count.get();
            let view = buffer::View::new(source)
                .try_get(*consumed..end)
                .map_err(hold::Error::from)?;
            let choice = crate::INGRESS_RETENTION.can_share(view.len(), &view);
            let mut bytes =
                core::mem::MaybeUninit::<storage::Shared<resident::State<'d>>>::uninit();
            if choice {
                <S as hold::raw::Retain<'d>>::try_retain(view, budget, &mut bytes)?;
            } else {
                <S as hold::raw::Retain<'d>>::try_copy(view, budget, &mut bytes)?;
            }
            // SAFETY: either successful Retain operation initialized this exact owner once.
            let bytes = unsafe { bytes.assume_init() };
            self.conn
                .ingress
                .input
                .push(bytes)
                .map_err(input::Full::reject)?;
            *consumed = end;
        }
    }
}

impl<'d, R, F, C, A, E> Ingress<'_, 'd, R, F, C, A, E>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    pub fn poll_event(&mut self) -> Option<event::Event<'d, R, Selected<F>, F::Block, E>> {
        let ready = ready::raw::Incoming::new(self.conn)?;
        Some(ready.into_event())
    }

    /// Consumes complete ordinary HEADERS while borrowing the receive owner.
    /// Unhandled bytes remain in `bytes` for the retained ingress path.
    pub fn borrow(&mut self, bytes: &mut &[u8]) -> Result<(), conn::Error> {
        loop {
            if !self.conn.ingress.input.is_ready()
                || !self.conn.ingress.input.bytes.is_empty()
                || self.conn.ingress.headers.pending().is_some()
            {
                return Ok(());
            }
            let Some(wire) = bytes.first_chunk::<{ frame::HEADER_LEN }>() else {
                return Ok(());
            };
            if wire[3] != numbers::Type::Headers as u8
                || wire[4] & (numbers::Flags::PADDED | numbers::Flags::PRIORITY) != 0
                || wire[4] & numbers::Flags::END_HEADERS == 0
            {
                return Ok(());
            }
            let header = layout::Header::read(wire).map_err(|error| {
                conn::Error::ParseError(numbers::ParseError::BadType(error.actual))
            })?;
            if header.length.into_u32() > self.conn.state.local.max_frame_size.into_u32() {
                return Ok(());
            }
            let total = frame::HEADER_LEN + header.length.into_usize();
            let Some((_, tail)) = bytes.split_at_checked(total) else {
                return Ok(());
            };
            self.prepare()?;
            let stream = header.try_stream().map_err(conn::Error::ParseError)?;
            let boundary = if header.flags.contains(numbers::Flags::END_STREAM) {
                Boundary::End
            } else {
                Boundary::More
            };
            let mut committed = false;
            let result = self.handle(
                stream,
                (boundary, Complete),
                frame::HEADER_LEN,
                header.length.into_usize(),
                total,
                Some((bytes, &mut committed)),
            );
            if committed {
                *bytes = tail;
            }
            self.finish_drive(result)?;
        }
    }

    pub fn ingest(&mut self, bytes: &[u8]) -> Result<(), conn::Error> {
        let bytes = if self.conn.ingress.headers.pending().is_some()
            && self.conn.ingress.input.bytes.is_empty()
        {
            if let Err(error) = self.prepare() {
                return match self.conn.ingress.input.append(bytes) {
                    Ok(()) => Err(error),
                    Err(input::Append::Full(full)) => Err(full.reject()),
                    Err(input::Append::Copy(error)) => Err(error.into()),
                };
            }
            let max = self.conn.state.local.max_frame_size;
            let result = self.try_feed(max, bytes);
            match result {
                Ok(Feed::Consumed) => {
                    self.conn.ingress.decoder_blocked = false;
                    return Ok(());
                }
                Err(error) => return self.finish_drive(Err(error)),
                Ok(Feed::Pending(bytes)) => bytes,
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

    pub fn ingest_owned(&mut self, bytes: C) -> Result<(), conn::Error> {
        let bytes = if self.conn.ingress.headers.pending().is_some()
            && self.conn.ingress.input.bytes.is_empty()
        {
            if let Err(error) = self.prepare() {
                return match self.conn.ingress.input.push(bytes) {
                    Ok(()) => Err(error),
                    Err(full) => Err(full.reject()),
                };
            }
            let max = self.conn.state.local.max_frame_size;
            let result = self.try_feed(max, bytes);
            match result {
                Ok(Feed::Consumed) => {
                    self.conn.ingress.decoder_blocked = false;
                    return Ok(());
                }
                Err(error) => return self.finish_drive(Err(error)),
                Ok(Feed::Pending(bytes)) => bytes,
            }
        } else {
            bytes
        };
        if let Err(full) = self.conn.ingress.input.push(bytes) {
            self.flush_with(full)?;
        }
        self.resume()
    }

    /// Pulls owners only while decoding needs input.
    pub fn ingest_from<I: Iterator<Item = C>>(
        &mut self,
        source: &mut I,
    ) -> Result<(), conn::Error> {
        self.prepare()?;
        let result = self.drive_run(source);
        self.finish_drive(result)
    }

    fn flush_with(&mut self, full: input::Full<C>) -> Result<(), conn::Error> {
        let (bytes, error) = full.into_parts();
        self.prepare()?;
        let max = self.conn.state.local.max_frame_size;
        {
            let error = error;
            if self.conn.ingress.headers.pending().is_none() {
                return Err(error);
            }
            self.run(max, &mut iter::empty())?;
        }
        match self.conn.ingress.input.push(bytes) {
            Ok(()) => Ok(()),
            Err(full) => Err(full.reject()),
        }
    }

    pub fn resume(&mut self) -> Result<(), conn::Error> {
        self.prepare()?;
        let result = self.drive_run(&mut iter::empty());
        self.finish_drive(result)
    }

    fn prepare(&mut self) -> Result<(), conn::Error> {
        if self.conn.state.active_streams.reset_len() != 0 {
            self.conn.state.flush_resets(&mut self.conn.egress.outbound);
        }
        self.conn.egress.outbound.check().map_err(|cause| {
            self.conn.ingress.decoder_blocked = true;
            conn::Error::from(cause)
        })?;
        Ok(())
    }

    fn finish_drive(&mut self, result: Result<(), conn::Error>) -> Result<(), conn::Error> {
        let result =
            result.and_then(|()| self.conn.egress.outbound.check().map_err(conn::Error::from));
        self.conn.ingress.decoder_blocked = result.as_ref().is_err_and(|error| error.is_pressure());
        result
    }

    fn acknowledge(&mut self, header: layout::Header) -> Result<(), conn::Error> {
        let event = self.conn.ingress.events.vacant()?;
        header.check_conn().map_err(conn::Error::ParseError)?;
        if header.length != numbers::Length::ZERO {
            return Err(conn::Error::ParseError(numbers::ParseError::SettingsSize {
                actual: header.length.into_usize(),
                ack: frame::Ack::Complete,
            }));
        }
        let maximum = self.conn.state.local.header_table_size;
        self.conn.ingress.headers.acknowledge(maximum as usize)?;
        event.push_back(event::Event::SettingsAck);
        self.conn.state.lifecycle.mark_acked();
        Ok(())
    }

    fn drive_run(&mut self, source: &mut impl Iterator<Item = C>) -> Result<(), conn::Error> {
        loop {
            use conn::ingress::{self, input::Preface};
            let max = self.conn.state.local.max_frame_size;
            let preface = {
                let ingress::Ingress { input, events, .. } = &mut self.conn.ingress;
                input.poll_preface(events, max)?
            };
            let header = match preface {
                Preface::Established => break,
                Preface::Progress => continue,
                Preface::Missing => match self.conn.ingress.input.refill(source)? {
                    Refill::Added => continue,
                    Refill::Exhausted => return Ok(()),
                },
                Preface::Settings(header) => header,
            };
            self.conn.ingress.events.try_admit()?;
            let ack = frame::Ack::from(header.flags);
            if header.kind != numbers::Type::Settings
                || ack == frame::Ack::Complete
                || !header.stream_id.is_zero()
            {
                return Err(conn::Error::InitialSettings {
                    kind: header.kind as u8,
                    ack,
                    stream: header.stream_id,
                });
            }
            if !header.length.into_u32().is_multiple_of(6) {
                return Err(conn::Error::ParseError(numbers::ParseError::SettingsSize {
                    actual: header.length.into_usize(),
                    ack: frame::Ack::Required,
                }));
            }
            settings::apply(self.conn, header)?;
            self.conn.ingress.input.establish();
        }

        'frames: loop {
            use numbers::{Flags, ParseError, Type};
            let max = self.conn.state.local.max_frame_size;
            if self.conn.ingress.headers.pending().is_some() {
                self.run(max, source)?;
                if self.conn.ingress.headers.pending().is_some() {
                    return Ok(());
                }
                continue;
            }
            let header = match self.conn.ingress.input.next_frame(max)? {
                Some(header) => header,
                None => match self.conn.ingress.input.refill(source)? {
                    Refill::Added => continue,
                    Refill::Exhausted => return Ok(()),
                },
            };
            let total = frame::HEADER_LEN + header.length.into_usize();
            let emits = match header.kind {
                Type::Settings => frame::Ack::from(header.flags) == frame::Ack::Required,
                Type::Ping | Type::GoAway | Type::RstStream => true,
                Type::Headers
                | Type::PushPromise
                | Type::Continuation
                | Type::Data
                | Type::WindowUpdate
                | Type::Priority => false,
            };
            if emits {
                self.conn.ingress.events.try_admit()?;
            }
            match header.kind {
                Type::Settings => match frame::Ack::from(header.flags) {
                    frame::Ack::Complete => self.acknowledge(header)?,
                    frame::Ack::Required => {
                        header.check_conn().map_err(conn::Error::ParseError)?;
                        if !header.length.into_u32().is_multiple_of(6) {
                            return Err(conn::Error::ParseError(ParseError::SettingsSize {
                                actual: header.length.into_usize(),
                                ack: frame::Ack::Required,
                            }));
                        }
                        settings::apply(self.conn, header)?;
                        continue;
                    }
                },
                Type::Ping => {
                    let mut bytes = [0; 8];
                    self.conn.ingress.input.copy_frame(header, &mut bytes)?;
                    let parsed =
                        payload::Ping::parse(header, &bytes).map_err(conn::Error::ParseError)?;
                    match parsed.ack {
                        frame::Ack::Required => {
                            let pong = payload::Ping {
                                ack: frame::Ack::Complete,
                                opaque: parsed.opaque,
                            };
                            let wire = pong.wire_bytes();
                            let append = self.conn.egress.outbound.try_append([&wire])?;
                            self.conn
                                .ingress
                                .input
                                .bytes
                                .try_consume(total)
                                .map_err(conn::Error::Consume)?;
                            append.commit();
                            self.conn.ingress.events.push(event::Event::Ping {
                                ack: frame::Ack::Required,
                                opaque: parsed.opaque,
                            })?;
                            continue;
                        }
                        frame::Ack::Complete => {
                            self.conn.ingress.events.push(event::Event::Ping {
                                ack: frame::Ack::Complete,
                                opaque: parsed.opaque,
                            })?
                        }
                    }
                }
                Type::GoAway => {
                    if header.length.into_u32() < 8 {
                        return Err(conn::Error::ParseError(ParseError::FrameMinimum {
                            kind: Type::GoAway,
                            actual: header.length.into_usize(),
                            minimum: 8,
                        }));
                    }
                    let mut prefix = [0; 8];
                    self.conn
                        .ingress
                        .input
                        .copy(frame::HEADER_LEN, &mut prefix)?;
                    let parsed =
                        payload::GoAway::parse(header, &prefix).map_err(conn::Error::ParseError)?;
                    let len = header.length.into_usize() - prefix.len();
                    let debug = self
                        .conn
                        .ingress
                        .input
                        .retain_data(frame::HEADER_LEN + prefix.len(), len)?;
                    self.conn.state.lifecycle.goaway_received = Some(parsed.error());
                    self.conn.ingress.events.push(event::Event::GoAway {
                        last_stream_id: parsed.last(),
                        error: parsed.error(),
                        debug,
                    })?;
                }
                Type::WindowUpdate => {
                    use payload::WindowUpdate;
                    let mut bytes = [0; 4];
                    self.conn.ingress.input.copy_frame(header, &mut bytes)?;
                    let parsed =
                        WindowUpdate::parse(header, &bytes).map_err(conn::Error::ParseError)?;
                    self.conn
                        .ingress
                        .input
                        .bytes
                        .try_consume(total)
                        .map_err(conn::Error::Consume)?;
                    let Some(proof) = parsed.stream_id.nonzero() else {
                        let blocked = self.conn.state.flow.send_window.available() == 0;
                        self.conn
                            .state
                            .flow
                            .send_window
                            .increase(parsed.increment)
                            .map_err(conn::Error::Increase)?;
                        if blocked && self.conn.state.flow.send_window.available() != 0 {
                            self.conn.state.flow.mark_open();
                        }
                        continue 'frames;
                    };
                    let id = proof.get();
                    let state::State {
                        active_streams: active,
                        stream_history: history,
                        ..
                    } = &mut self.conn.state;
                    match active.add_send(history, proof, parsed.increment)? {
                        registry::raw::Update::Applied => Ok(()),
                        registry::raw::Update::Past(history::Past::Idle) => {
                            Err(conn::Error::Protocol(conn::Protocol::Idle(id)))
                        }
                        registry::raw::Update::Past(history::Past::Closed) => Ok(()),
                    }?;
                    continue;
                }
                Type::Headers => {
                    let sid = header.try_stream().map_err(conn::Error::ParseError)?;
                    let (mut start, mut len) = self.conn.ingress.input.unpadded(header)?;
                    if header.flags.contains(Flags::PRIORITY) {
                        use layout::Priority;
                        if len < 5 {
                            return Err(conn::Error::ParseError(ParseError::FrameMinimum {
                                kind: Type::Headers,
                                actual: len,
                                minimum: 5,
                            }));
                        }
                        let mut bytes = [0; 5];
                        self.conn.ingress.input.copy(start, &mut bytes)?;
                        Priority::read(&bytes)
                            .check(sid)
                            .map_err(conn::Error::ParseError)?;
                        start += bytes.len();
                        len -= bytes.len();
                    }
                    let boundary = if header.flags.contains(Flags::END_STREAM) {
                        Boundary::End
                    } else {
                        Boundary::More
                    };
                    let chain = frame::Block::from_flags(header.flags);
                    self.handle(sid, (boundary, chain), start, len, total, None)?;
                    continue;
                }
                Type::Data => {
                    let machine::Connection {
                        ingress,
                        egress,
                        state,
                        ..
                    } = &mut *self.conn;
                    state.receive(header, &mut ingress.input, &mut ingress.events, egress)?;
                    continue;
                }
                Type::Continuation => {
                    return Err(conn::Error::Continuation(conn::Continuation::Unexpected(
                        header.stream_id,
                    )));
                }
                Type::RstStream => {
                    let mut bytes = [0; 4];
                    self.conn.ingress.input.copy_frame(header, &mut bytes)?;
                    let parsed = controls::RstStream::parse(header, &bytes)
                        .map_err(conn::Error::ParseError)?;
                    self.conn
                        .ingress
                        .input
                        .bytes
                        .try_consume(total)
                        .map_err(conn::Error::Consume)?;
                    let proof = parsed.stream();
                    let id = proof.get();

                    let (key, resets) = match self
                        .conn
                        .state
                        .active_streams
                        .store
                        .lookup(&self.conn.state.stream_history, proof)
                    {
                        registry::raw::Lookup::Class(history::Past::Idle) => {
                            return Err(conn::Error::Protocol(conn::Protocol::Idle(id)));
                        }
                        registry::raw::Lookup::Class(history::Past::Closed) => {
                            let retired =
                                self.conn.state.retire_write::<E>(&mut self.conn.egress, id);
                            if let Some(write) = retired {
                                self.conn
                                    .ingress
                                    .events
                                    .push(event::Event::EgressRetired { write })?;
                            }
                            continue 'frames;
                        }
                        registry::raw::Lookup::Active(key, _) => {
                            let resets = self.conn.state.lifecycle.peer_reset_count.next()?;
                            (key, resets)
                        }
                    };
                    let retired = self
                        .conn
                        .state
                        .retire_write::<E>(&mut self.conn.egress, key.id());
                    self.conn
                        .state
                        .active_streams
                        .remove_key(key, self.conn.state.lifecycle.is_queued());
                    self.conn.ingress.events.push(event::Event::StreamReset {
                        stream_id: key,
                        error: parsed.error(),
                        retired,
                        validation: None,
                    })?;
                    self.conn.state.lifecycle.peer_reset_count = resets;
                    continue;
                }
                Type::PushPromise => {
                    let stream = header.try_stream().map_err(conn::Error::ParseError)?;
                    let (start, len) = self.conn.ingress.input.unpadded(header)?;
                    if len < 4 {
                        return Err(conn::Error::ParseError(ParseError::FrameMinimum {
                            kind: Type::PushPromise,
                            actual: len,
                            minimum: 4,
                        }));
                    }
                    let mut wire = [0; 4];
                    self.conn.ingress.input.copy(start, &mut wire)?;
                    let promised = stream::Id::from_wire(u32::from_be_bytes(wire));
                    let promised =
                        promised
                            .nonzero()
                            .ok_or(conn::Error::ParseError(ParseError::Promise {
                                stream: stream.get(),
                                promised,
                            }))?;
                    let start = start + 4;
                    let len = len - 4;
                    let chain = frame::Block::from_flags(header.flags);
                    if matches!(Endpoint::of::<R>(), Endpoint::Server) {
                        return Err(conn::Error::Protocol(conn::Protocol::Push(
                            conn::Push::Server,
                        )));
                    }
                    if matches!(self.conn.state.local.enable_push, config::Push::Disabled)
                        && self.conn.state.lifecycle.is_acked()
                    {
                        return Err(conn::Error::Protocol(conn::Protocol::Push(
                            conn::Push::Disabled,
                        )));
                    }
                    let assoc = self
                        .conn
                        .state
                        .active_streams
                        .association(&self.conn.state.stream_history, stream)
                        .map_err(|cause| {
                            conn::Error::Protocol(conn::Protocol::Association(cause))
                        })?;
                    if matches!(chain, frame::Block::End) {
                        let machine::Connection {
                            ingress,
                            egress,
                            state,
                            ..
                        } = &mut *self.conn;
                        let ingress::Ingress {
                            input,
                            events,
                            headers,
                            ..
                        } = &mut *ingress;
                        let mut input = header::Input::Queued(input);
                        let prepared = headers.prepare::<C, A, E>(
                            &mut input,
                            events,
                            headers::Fragment {
                                start,
                                len,
                                total,
                                kind: block::Kind::PushPromise,
                            },
                        )?;
                        commit_push::<R, F, C, E>(
                            stream,
                            promised,
                            assoc,
                            &mut egress.outbound,
                            state,
                            prepared,
                        )?;
                        continue 'frames;
                    }
                    let pending = headers::Pending {
                        stream_id: stream,
                        kind: headers::Kind::PushPromise {
                            promised,
                            associated: assoc,
                        },
                        continuations: headers::Continuation::ZERO,
                    };
                    let ingress = &mut self.conn.ingress;
                    let ingress::Ingress { input, headers, .. } = ingress;
                    let mut input = header::Input::Queued(input);
                    headers.begin::<C, A>(
                        Some(block::Kind::PushPromise),
                        pending,
                        &mut input,
                        headers::Fragment {
                            start,
                            len,
                            total,
                            kind: block::Kind::PushPromise,
                        },
                    )?;
                    continue;
                }
                Type::Priority => {
                    use controls::Priority;
                    let mut bytes = [0; 5];
                    self.conn.ingress.input.copy_frame(header, &mut bytes)?;
                    Priority::read(header, &bytes).map_err(conn::Error::ParseError)?;
                }
            }
            self.conn
                .ingress
                .input
                .bytes
                .try_consume(total)
                .map_err(conn::Error::Consume)?;
        }
    }

    fn try_feed<T: AsRef<[u8]>>(
        &mut self,
        max: numbers::Limit,
        input: T,
    ) -> Result<Feed<T>, conn::Error> {
        let bytes = input.as_ref();
        if self.conn.ingress.headers.pending().is_none()
            || !self.conn.ingress.input.bytes.is_empty()
        {
            return Ok(Feed::Pending(input));
        }
        let Some((head, part)) = bytes.split_first_chunk::<{ frame::HEADER_LEN }>() else {
            return Ok(Feed::Pending(input));
        };
        let header = layout::Header::read(head)
            .map_err(|error| conn::Error::Continuation(conn::Continuation::Type(error.actual)))?;
        let total = input::frame_len(header.kind as u8, header.length, max)?;
        if total != bytes.len() {
            return Ok(Feed::Pending(input));
        }
        let head = self.conn.ingress.headers.try_head_mut()?;
        let chain = continuation_frame(header, head.stream_id)?;
        if matches!(chain, frame::Block::End) {
            return Ok(Feed::Pending(input));
        }
        let count = head.continuations.next()?;
        head.continuations = count;
        self.conn.ingress.headers.feed_direct::<A>(part)?;
        Ok(Feed::Consumed)
    }

    fn run(
        &mut self,
        max: numbers::Limit,
        source: &mut impl Iterator<Item = C>,
    ) -> Result<(), conn::Error> {
        let head = self.conn.ingress.headers.try_pending()?;
        let stream = head.stream_id;
        let id = stream.get();
        let kind = head.kind;
        'input: loop {
            if self.conn.ingress.input.bytes.is_empty() {
                let owner = match source.next() {
                    Some(owner) => owner,
                    None => return Ok(()),
                };
                let owner = match self.try_feed(max, owner)? {
                    Feed::Consumed => continue 'input,
                    Feed::Pending(owner) => owner,
                };
                match self.conn.ingress.input.push(owner) {
                    Ok(()) => {}
                    Err(full) => return Err(full.reject()),
                }
            }
            let read = {
                let mut offset = 0usize;
                let ingress::Ingress {
                    input,
                    headers: blocks,
                    ..
                } = &mut self.conn.ingress;
                let mut scan = input::Scan::new(&input.bytes);
                loop {
                    let (header, total) = match scan.read(offset, max)? {
                        Some(header) => header,
                        None => break Read::Refill(offset),
                    };
                    let chain = continuation_frame(header, stream)?;
                    let count = blocks.try_pending()?.continuations.next()?;
                    let start = offset + frame::HEADER_LEN;
                    let range = start..total;
                    if matches!(chain, frame::Block::End) {
                        break Read::Complete {
                            range,
                            total,
                            count,
                            consumed: offset,
                        };
                    }
                    blocks.try_head_mut()?.continuations = count;
                    blocks.feed_range::<C, A>(input, range)?;
                    offset = total;
                }
            };
            let (range, total, count, offset) = match read {
                Read::Complete {
                    range,
                    total,
                    count,
                    consumed,
                } => (range, total, count, consumed),
                Read::Refill(offset) => {
                    self.conn
                        .ingress
                        .input
                        .bytes
                        .try_consume(offset)
                        .map_err(conn::Error::Consume)?;
                    match self.conn.ingress.input.refill(source)? {
                        Refill::Added => continue 'input,
                        Refill::Exhausted => return Ok(()),
                    }
                }
            };

            let emit = match kind {
                headers::Kind::Headers {
                    action: headers::Action::Deliver,
                    ..
                }
                | headers::Kind::PushPromise { .. } => true,
                headers::Kind::Headers {
                    action: headers::Action::Reset(_),
                    ..
                } => self.conn.state.active_streams.store.find(stream).is_some(),
            };
            if emit {
                match self.conn.ingress.events.try_admit() {
                    Ok(()) => {}
                    Err(error) => {
                        self.conn
                            .ingress
                            .input
                            .bytes
                            .try_consume(offset)
                            .map_err(conn::Error::Consume)?;
                        return Err(error);
                    }
                }
            }
            self.conn.ingress.headers.try_head_mut()?.continuations = count;

            let machine::Connection {
                ingress: recv,
                egress,
                state,
                ..
            } = &mut *self.conn;
            let state::State {
                active_streams: active,
                stream_history: past,
                lifecycle: life,
                ..
            } = &mut *state;
            let ingress::Ingress {
                input,
                events,
                headers: blocks,
                ..
            } = &mut *recv;
            return match kind {
                headers::Kind::Headers {
                    action: headers::Action::Reset(error),
                    ..
                } => {
                    let (key, notify) = {
                        let entry = match registry::raw::Transition::find(
                            &mut active.store,
                            &mut active.send_wakes,
                            past,
                            stream,
                        ) {
                            Ok(entry) => entry,
                            Err(_) => {
                                blocks.finish_drop::<C, A>(input, range, total)?;
                                return egress.outbound.reset(id, error);
                            }
                        };
                        let slot = events.vacant()?;
                        blocks.finish_drop::<C, A>(input, range.clone(), total)?;
                        let key = entry.key();
                        let notify = events::Reset::new(slot, None);
                        entry.reset(
                            error,
                            &mut active.pending_reset,
                            &mut active.reset_count,
                            life.is_queued(),
                        );
                        (key, notify)
                    };
                    state.finish_reset(egress, key, error, Some(notify))
                }
                headers::Kind::Headers {
                    boundary,
                    action: headers::Action::Deliver,
                    ..
                } => {
                    let ready = blocks.resume::<C, A, E>(input, events, range, total)?;
                    let done = match registry::raw::Transition::find(
                        &mut active.store,
                        &mut active.send_wakes,
                        past,
                        stream,
                    ) {
                        Ok(entry) => complete::<R, _, _, _>(
                            entry,
                            ready,
                            boundary,
                            life.is_queued(),
                            &mut active.pending_reset,
                            &mut active.reset_count,
                        )?,
                        Err(past) => {
                            ready.discard();
                            return match past {
                                history::Past::Closed => Ok(()),
                                history::Past::Idle => {
                                    Err(conn::Error::Protocol(conn::Protocol::Idle(id)))
                                }
                            };
                        }
                    };
                    match done {
                        Outcome::Done => Ok(()),
                        Outcome::Reset(key, error, notify) => {
                            state.finish_reset(egress, key, error, notify)
                        }
                    }
                }
                headers::Kind::PushPromise {
                    promised: push,
                    associated: assoc,
                } => {
                    let ready = blocks.resume::<C, A, E>(input, events, range, total)?;
                    commit_push::<R, F, C, E>(
                        stream,
                        push,
                        assoc,
                        &mut egress.outbound,
                        state,
                        ready,
                    )
                }
            };
        }
    }

    fn handle(
        &mut self,
        stream: stream::Nonzero,
        mode: (Boundary, impl Into<frame::Block>),
        start: usize,
        len: usize,
        total: usize,
        borrowed: Option<(&[u8], &mut bool)>,
    ) -> Result<(), conn::Error> {
        let (boundary, chain) = mode;
        let chain = chain.into();
        let id = stream.get();
        let machine::Connection {
            ingress,
            egress,
            state,
            ..
        } = &mut *self.conn;
        let state::State {
            local,
            peer,
            lifecycle: life,
            active_streams: active,
            stream_history: history,
            ..
        } = &mut *state;
        let ingress::Ingress {
            input,
            events,
            headers,
            ..
        } = ingress;
        let mut input = match borrowed {
            Some((bytes, consumed)) => header::Input::Borrowed { bytes, consumed },
            None => header::Input::Queued(input),
        };
        let limit = match local.max_concurrent_streams {
            Some(limit) => limit as usize,
            None => usize::MAX,
        };
        let outcome;
        'open: {
            let admitted = registry::raw::Admission::new(
                &mut active.store,
                &mut active.send_wakes,
                history,
                stream,
                limit,
            );
            let flow = match admitted {
                registry::raw::Admission::Active(entry) => {
                    let done = 'active: {
                        let section = entry.get().section();
                        let action =
                            if matches!((section, boundary), (Section::Trailing, Boundary::More)) {
                                headers::Action::Reset(numbers::ErrorCode::ProtocolError)
                            } else {
                                headers::Action::Deliver
                            };
                        if matches!(chain, frame::Block::More) {
                            let pending = headers::Pending {
                                stream_id: stream,
                                kind: headers::Kind::Headers {
                                    boundary,
                                    section,
                                    action,
                                },
                                continuations: headers::Continuation::ZERO,
                            };
                            let kind = match action {
                                headers::Action::Deliver => Some(header::kind(section)),
                                headers::Action::Reset(_) => None,
                            };
                            headers.begin::<C, A>(
                                kind,
                                pending,
                                &mut input,
                                headers::Fragment {
                                    start,
                                    len,
                                    total,
                                    kind: header::kind(section),
                                },
                            )?;
                            break 'active Outcome::Done;
                        }
                        if let headers::Action::Reset(error) = action {
                            let vacancy = events.vacant()?;
                            headers.discard(
                                &mut input,
                                headers::Fragment {
                                    start,
                                    len,
                                    total,
                                    kind: header::kind(section),
                                },
                            )?;
                            let reset = events::Reset::new(vacancy, None);
                            let key = entry.key();
                            entry.reset(
                                error,
                                &mut active.pending_reset,
                                &mut active.reset_count,
                                life.is_queued(),
                            );
                            break 'active Outcome::Reset(key, error, Some(reset));
                        }
                        let prepared = headers.prepare::<C, A, E>(
                            &mut input,
                            events,
                            headers::Fragment {
                                start,
                                len,
                                total,
                                kind: header::kind(section),
                            },
                        )?;
                        complete::<R, _, _, _>(
                            entry,
                            prepared,
                            boundary,
                            life.is_queued(),
                            &mut active.pending_reset,
                            &mut active.reset_count,
                        )?
                    };
                    ControlFlow::Break(done)
                }
                registry::raw::Admission::Exhausted(id) => {
                    return Err(conn::Error::Admission(conn::Admission::IdentityExhausted(
                        id,
                    )));
                }
                registry::raw::Admission::Full(_) | registry::raw::Admission::Open(_, _)
                    if matches!(Endpoint::of::<R>(), Endpoint::Client) =>
                {
                    return Err(conn::Error::Protocol(conn::Protocol::Idle(id)));
                }
                registry::raw::Admission::Past(history::Past::Closed) => {
                    ControlFlow::Continue(Opening::Reset(numbers::ErrorCode::StreamClosed))
                }
                registry::raw::Admission::Past(history::Past::Idle) => {
                    return Err(conn::Error::Protocol(conn::Protocol::Peer {
                        actual: id,
                        last: history.last_peer_id(),
                        endpoint: Endpoint::of::<R>(),
                    }));
                }
                registry::raw::Admission::Full(opening) => {
                    ControlFlow::Continue(Opening::Refuse(opening))
                }
                registry::raw::Admission::Open(vacant, opening) => {
                    if life.is_goaway() {
                        ControlFlow::Continue(Opening::Refuse(opening))
                    } else {
                        ControlFlow::Continue(Opening::Open(vacant, opening))
                    }
                }
            };
            let opening = match flow {
                ControlFlow::Continue(opening) => opening,
                ControlFlow::Break(done) => {
                    outcome = done;
                    break 'open;
                }
            };
            let action = match &opening {
                Opening::Open(_, _) => headers::Action::Deliver,
                Opening::Refuse(_) => headers::Action::Reset(numbers::ErrorCode::RefusedStream),
                Opening::Reset(error) => headers::Action::Reset(*error),
            };
            if matches!(chain, frame::Block::More) {
                let pending = headers::Pending {
                    stream_id: stream,
                    kind: headers::Kind::Headers {
                        boundary,
                        section: Section::Initial,
                        action,
                    },
                    continuations: headers::Continuation::ZERO,
                };
                let kind = match action {
                    headers::Action::Deliver => Some(block::Kind::Initial),
                    headers::Action::Reset(_) => None,
                };
                headers.begin::<C, A>(
                    kind,
                    pending,
                    &mut input,
                    headers::Fragment {
                        start,
                        len,
                        total,
                        kind: block::Kind::Initial,
                    },
                )?;
                match opening {
                    Opening::Open(vacant, opening) => {
                        vacant.insert(
                            stream::Lifecycle::new(),
                            peer.initial_window_size,
                            local.initial_window_size,
                            0,
                            false,
                        );
                        opening.commit();
                    }
                    Opening::Refuse(opening) => opening.commit(),
                    Opening::Reset(_) => {}
                }
                return Ok(());
            }
            let (vacant, opening) = match opening {
                Opening::Open(vacant, opening) => (vacant, opening),
                Opening::Refuse(opening) => {
                    headers.discard(
                        &mut input,
                        headers::Fragment {
                            start,
                            len,
                            total,
                            kind: block::Kind::Initial,
                        },
                    )?;
                    opening.commit();
                    egress
                        .outbound
                        .reset(id, numbers::ErrorCode::RefusedStream)?;
                    return Ok(());
                }
                Opening::Reset(error) => {
                    headers.discard(
                        &mut input,
                        headers::Fragment {
                            start,
                            len,
                            total,
                            kind: block::Kind::Initial,
                        },
                    )?;
                    egress.outbound.reset(id, error)?;
                    return Ok(());
                }
            };
            let prepared = headers.prepare::<C, A, E>(
                &mut input,
                events,
                headers::Fragment {
                    start,
                    len,
                    total,
                    kind: block::Kind::Initial,
                },
            )?;
            fresh(
                vacant,
                opening,
                prepared,
                local,
                peer,
                boundary,
                life.is_queued(),
                &mut egress.outbound,
                id,
            )?;
            outcome = Outcome::Done;
        }
        match outcome {
            Outcome::Done => {}
            Outcome::Reset(key, error, notify) => {
                state.finish_reset(egress, key, error, notify)?;
            }
        }
        Ok(())
    }
}

fn rejected<'a, 'd, R, F, C, E, H>(
    entry: registry::raw::Transition<'_>,
    prepared: header::Prepared<'a, 'd, F, C, E, R, H>,
    error: numbers::ErrorCode,
    queued: bool,
    head: &mut Option<stream::Key>,
    resets: &mut usize,
) -> Outcome<'a, 'd, F, E, R>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage,
    E: event::Evidence,
{
    let key = entry.key();
    let notify = match Endpoint::of::<R>() {
        Endpoint::Client => true,
        Endpoint::Server => matches!(entry.get().section(), Section::Trailing),
    };
    let reset = if notify {
        Some(prepared.reject())
    } else {
        prepared.discard();
        None
    };
    entry.reset(error, head, resets, queued && notify);
    Outcome::Reset(key, error, reset)
}

fn content(
    framing: block::Framing,
    method: Method,
    boundary: Boundary,
) -> Result<(stream::Content, u64), numbers::ErrorCode> {
    let (content, left) = framing.content(method)?;
    let left = content.receive(left, 0, matches!(boundary, Boundary::End))?;
    Ok((content, left))
}

fn complete_typed<'a, 'd, R, F, C, E, T, const TRAILING: bool>(
    mut entry: registry::raw::Transition<'_>,
    prepared: header::Prepared<'a, 'd, F, C, E, R, Head<F, T>>,
    framing: block::Framing,
    boundary: Boundary,
    interim: bool,
    queued: bool,
    head: &mut Option<stream::Key>,
    resets: &mut usize,
) -> Result<Outcome<'a, 'd, F, E, R>, conn::Error>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage,
    E: event::Evidence,
    event::Event<'d, R, Selected<F>, F::Block, E>: From<(stream::Key, Boundary, Head<F, T>)>,
{
    let key = entry.key();
    let record = entry.active();
    if matches!(prepared.validation(), header::Validation::Rejected(_))
        || interim && matches!(boundary, Boundary::End)
    {
        return Ok(rejected::<R, _, _, _, _>(
            entry,
            prepared,
            numbers::ErrorCode::ProtocolError,
            queued,
            head,
            resets,
        ));
    }
    let next = match record.state.recv(stream::Event::Headers { boundary }) {
        Ok(next) => next,
        Err(error @ stream::Error::Protocol { .. }) => {
            prepared.discard();
            return Err(conn::Error::Transition(key.id(), error));
        }
        Err(stream::Error::StreamClosed { .. }) => {
            return Ok(rejected::<R, _, _, _, _>(
                entry,
                prepared,
                numbers::ErrorCode::StreamClosed,
                queued,
                head,
                resets,
            ));
        }
    };
    let contents = if TRAILING {
        record
            .content
            .trailers(record.remaining)
            .map(|()| (record.content, record.remaining))
            .map_err(numbers::ErrorCode::from)
    } else if interim {
        Ok((record.content, record.remaining))
    } else {
        content(framing, record.method.unwrap_or(Method::Other), boundary)
    };
    let (content, left) = match contents {
        Ok(content) => content,
        Err(error) => {
            return Ok(rejected::<R, _, _, _, _>(
                entry, prepared, error, queued, head, resets,
            ));
        }
    };
    record.state = next;
    record.content = content;
    record.remaining = left;
    if matches!(Endpoint::of::<R>(), Endpoint::Server) && !TRAILING {
        record.method = framing.method();
    }
    if !interim {
        record.finish_head();
    }
    if queued && matches!(boundary, Boundary::End) {
        unsafe { record.queue_end() };
    }
    prepared.commit(key, boundary);
    if next == stream::State::Closed {
        entry.remove(false);
    }
    Ok(Outcome::Done)
}

fn complete<'a, 'd, R, F, C, E>(
    entry: registry::raw::Transition<'_>,
    prepared: header::Prepared<'a, 'd, F, C, E, R>,
    boundary: Boundary,
    queued: bool,
    pending: &mut Option<stream::Key>,
    resets: &mut usize,
) -> Result<Outcome<'a, 'd, F, E, R>, conn::Error>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage,
    E: event::Evidence,
{
    let header::Prepared {
        frame,
        event,
        head,
        validation: check,
    } = prepared;
    match head {
        Final::Initial(head, framing) => {
            let interim = block::Initial::informational(head.control());
            complete_typed::<R, _, _, _, _, false>(
                entry,
                header::Prepared {
                    frame,
                    event,
                    head,
                    validation: check,
                },
                framing,
                boundary,
                interim,
                queued,
                pending,
                resets,
            )
        }
        Final::Other(head, framing) => complete_typed::<R, _, _, _, _, true>(
            entry,
            header::Prepared {
                frame,
                event,
                head,
                validation: check,
            },
            framing,
            boundary,
            false,
            queued,
            pending,
            resets,
        ),
        Final::Rejected(head) => Ok(rejected::<R, _, _, _, _>(
            entry,
            header::Prepared {
                frame,
                event,
                head,
                validation: check,
            },
            numbers::ErrorCode::ProtocolError,
            queued,
            pending,
            resets,
        )),
    }
}

fn refuse<'d, R, F, C, E, H>(
    prepared: header::Prepared<'_, 'd, F, C, E, R, H>,
    opening: history::Peer<'_, R>,
    outbound: &mut outputs::Outbound<'d>,
    id: stream::Id,
    error: numbers::ErrorCode,
) -> Result<(), conn::Error>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage,
    E: event::Evidence,
{
    prepared.discard();
    opening.commit();
    outbound.reset(id, error)
}

fn fresh_typed<'d, R, F, C, E, T>(
    vacant: registry::raw::Vacant<'_>,
    opening: history::Peer<'_, R>,
    prepared: header::Prepared<'_, 'd, F, C, E, R, Head<F, T>>,
    framing: block::Framing,
    local: &config::Settings,
    peer: &config::Settings,
    boundary: Boundary,
    queued: bool,
    outbound: &mut outputs::Outbound<'d>,
    id: stream::Id,
) -> Result<(), conn::Error>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage,
    E: event::Evidence,
    event::Event<'d, R, Selected<F>, F::Block, E>: From<(stream::Key, Boundary, Head<F, T>)>,
{
    let contents = match prepared.validation() {
        header::Validation::Valid => content(framing, Method::Other, boundary),
        header::Validation::Rejected(_) => Err(numbers::ErrorCode::ProtocolError),
    };
    let (content, left) = match contents {
        Ok(content) => content,
        Err(error) => return refuse(prepared, opening, outbound, id, error),
    };
    let key = vacant.insert(
        stream::Lifecycle::open_remote(boundary, framing.method(), content),
        peer.initial_window_size,
        local.initial_window_size,
        left,
        queued && matches!(boundary, Boundary::End),
    );
    opening.commit();
    prepared.commit(key, boundary);
    Ok(())
}

fn fresh<'d, R, F, C, E>(
    vacant: registry::raw::Vacant<'_>,
    opening: history::Peer<'_, R>,
    prepared: header::Prepared<'_, 'd, F, C, E, R>,
    local: &config::Settings,
    peer: &config::Settings,
    boundary: Boundary,
    queued: bool,
    outbound: &mut outputs::Outbound<'d>,
    id: stream::Id,
) -> Result<(), conn::Error>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage,
    E: event::Evidence,
{
    let header::Prepared {
        frame,
        event,
        head,
        validation: check,
    } = prepared;
    match head {
        Final::Initial(head, framing) => fresh_typed(
            vacant,
            opening,
            header::Prepared {
                frame,
                event,
                head,
                validation: check,
            },
            framing,
            local,
            peer,
            boundary,
            queued,
            outbound,
            id,
        ),
        Final::Other(head, framing) => fresh_typed(
            vacant,
            opening,
            header::Prepared {
                frame,
                event,
                head,
                validation: check,
            },
            framing,
            local,
            peer,
            boundary,
            queued,
            outbound,
            id,
        ),
        Final::Rejected(head) => refuse(
            header::Prepared {
                frame,
                event,
                head,
                validation: check,
            },
            opening,
            outbound,
            id,
            numbers::ErrorCode::ProtocolError,
        ),
    }
}

fn commit_push<'d, R, F, C, E>(
    stream: stream::Nonzero,
    promised: stream::Nonzero,
    assoc: registry::raw::Association,
    outbound: &mut outputs::Outbound<'d>,
    state: &mut state::State<R>,
    prepared: header::Prepared<'_, 'd, F, C, E, R>,
) -> Result<(), conn::Error>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
    E: event::Evidence,
{
    let state::State {
        local,
        peer,
        active_streams: streams,
        stream_history: seen,
        lifecycle: life,
        ..
    } = state;
    let goaway = life.is_goaway();
    match assoc {
        registry::raw::Association => {}
    }
    let id = stream.get();
    let target = promised.get();
    let limit = match local.max_concurrent_streams {
        Some(limit) => limit as usize,
        None => usize::MAX,
    };
    let (vacant, opening) = match registry::raw::Admission::new(
        &mut streams.store,
        &mut streams.send_wakes,
        seen,
        promised,
        limit,
    ) {
        registry::raw::Admission::Exhausted(id) => {
            prepared.discard();
            return Err(conn::Error::Admission(conn::Admission::IdentityExhausted(
                id,
            )));
        }
        registry::raw::Admission::Active(_) | registry::raw::Admission::Past(_) => {
            prepared.discard();
            return Err(conn::Error::Protocol(conn::Protocol::Peer {
                actual: target,
                last: seen.last_peer_id(),
                endpoint: Endpoint::of::<R>(),
            }));
        }
        registry::raw::Admission::Full(opening) => {
            let error = match prepared.validation() {
                header::Validation::Valid => numbers::ErrorCode::RefusedStream,
                header::Validation::Rejected(_) => numbers::ErrorCode::ProtocolError,
            };
            prepared.discard();
            opening.commit();
            return outbound.reset(target, error);
        }
        registry::raw::Admission::Open(vacant, opening) if !goaway => (vacant, opening),
        registry::raw::Admission::Open(_, opening) => {
            prepared.discard();
            opening.commit();
            return outbound.reset(target, numbers::ErrorCode::RefusedStream);
        }
    };
    let header::Prepared {
        frame,
        event,
        head,
        validation: check,
    } = prepared;
    match head {
        Final::Initial(head, framing) => reserve_push(
            vacant,
            opening,
            header::Prepared {
                frame,
                event,
                head,
                validation: check,
            },
            framing,
            peer,
            local,
            outbound,
            id,
            target,
        ),
        Final::Other(head, framing) => reserve_push(
            vacant,
            opening,
            header::Prepared {
                frame,
                event,
                head,
                validation: check,
            },
            framing,
            peer,
            local,
            outbound,
            id,
            target,
        ),
        Final::Rejected(head) => refuse(
            header::Prepared {
                frame,
                event,
                head,
                validation: check,
            },
            opening,
            outbound,
            target,
            numbers::ErrorCode::ProtocolError,
        ),
    }
}

fn reserve_push<'d, R, F, C, E, T>(
    vacant: registry::raw::Vacant<'_>,
    opening: history::Peer<'_, R>,
    prepared: header::Prepared<'_, 'd, F, C, E, R, Head<F, T>>,
    framing: block::Framing,
    peer: &config::Settings,
    local: &config::Settings,
    outbound: &mut outputs::Outbound<'d>,
    id: stream::Id,
    target: stream::Id,
) -> Result<(), conn::Error>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage,
    E: event::Evidence,
{
    if matches!(prepared.validation(), header::Validation::Rejected(_)) {
        return refuse(
            prepared,
            opening,
            outbound,
            target,
            numbers::ErrorCode::ProtocolError,
        );
    }
    let mut life = stream::Lifecycle::reserved();
    life.method = framing.method();
    let key = vacant.insert(
        life,
        peer.initial_window_size,
        local.initial_window_size,
        0,
        false,
    );
    opening.commit();
    prepared.promise(id, key);
    Ok(())
}

fn continuation_frame(
    header: layout::Header,
    stream: stream::Nonzero,
) -> Result<frame::Block, conn::Error> {
    use numbers::Type;

    let id = stream.get();

    if header.kind != Type::Continuation {
        return Err(conn::Error::Continuation(conn::Continuation::Type(
            header.kind as u8,
        )));
    }
    if header.stream_id != id {
        return Err(conn::Error::Continuation(conn::Continuation::Stream {
            expected: id,
            actual: header.stream_id,
        }));
    }
    let len = header.length.into_usize();
    let chain = frame::Block::from_flags(header.flags);
    if len == 0 && matches!(chain, frame::Block::More) {
        return Err(conn::Error::Continuation(conn::Continuation::Empty(
            header.stream_id,
        )));
    }
    Ok(chain)
}
