use core::{
    convert::Infallible,
    marker::PhantomData,
    ops::ControlFlow,
    ptr::{self, NonNull},
};
use o3::buffer::storage::{self, Shared};

use o3::buffer::{resident, segments};
use sark_core::{
    life::{self, owners, session},
    manifold::stream::Boundary,
};
use sark_http::{
    field,
    field::metadata::section::rules,
    owner::{self, cause, evidence},
    payload::response::Method,
};

use crate::{
    conn::{
        self, event,
        machine::{self, ops::state, streams},
        outputs::{
            self,
            headers::{self, Encoded},
            modes, payloads,
        },
        registry,
    },
    flow,
    frame::{self, layout, numbers},
    server::response,
    stream,
};

pub struct Writer<'a, 'd, R, F, C, A, E, P = stream::Key>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage + Into<Shared<resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    conn: NonNull<machine::Connection<'d, R, F, C, A, E>>,
    key: P,
    loan: PhantomData<&'a mut machine::Connection<'d, R, F, C, A, E>>,
}

impl<'a, 'd, R, F, C, A, E> Writer<'a, 'd, R, F, C, A, E>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage + Into<Shared<resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    pub fn new(
        conn: &'a mut machine::Connection<'d, R, F, C, A, E>,
        key: stream::Key,
    ) -> Result<Self, conn::Error> {
        conn.state
            .active_streams
            .store
            .record_at(key)
            .ok_or(conn::Error::InactiveStream(key))?;
        Ok(Self {
            conn: NonNull::from(conn),
            key,
            loan: PhantomData,
        })
    }

    pub(crate) fn method(&mut self) -> Result<Method, conn::Error> {
        // SAFETY: this plain writer owns the exclusive root loan and no field loan.
        let streams = &mut unsafe { self.conn.as_mut() }.state.active_streams;
        // SAFETY: new admitted this live key; the private root loan prevents
        // removal, replacement, or another conn operation.
        let row = unsafe {
            registry::raw::Transition::selected(
                &mut streams.store,
                &mut streams.send_wakes,
                self.key,
            )
        };
        row.get()
            .method
            .ok_or(conn::Error::InactiveStream(self.key))
    }

    pub(crate) fn prepare<S: field::Source>(
        mut self,
        source: S,
        boundary: Boundary,
    ) -> Result<Writer<'a, 'd, R, F, C, A, E, NonNull<Encoded>>, (Self, conn::Error)> {
        let selected = 'prepare: {
            // SAFETY: the plain phase exclusively owns the original root.
            let machine::Connection { state, egress, .. } = unsafe { self.conn.as_mut() };
            let streams = &mut state.active_streams;
            // SAFETY: new admitted this exact row under the unchanged root loan.
            let row = unsafe {
                registry::raw::Transition::selected(
                    &mut streams.store,
                    &mut streams.send_wakes,
                    self.key,
                )
            };
            let send = match stream::Sending::new(row.get().state, boundary) {
                Ok(send) => send,
                Err(error) => break 'prepare Err(conn::Error::Transition(self.key.id(), error)),
            };
            egress.headers.prepare(
                source,
                &state.peer,
                stream::raw::Marked::new(self.key, matches!(boundary, Boundary::End)),
                send,
            )
        };
        match selected {
            Ok(key) => Ok(Writer {
                conn: self.conn,
                key,
                loan: PhantomData,
            }),
            Err(error) => Err((self, error)),
        }
    }

    pub fn clear(&mut self) -> ControlFlow<()> {
        // SAFETY: the plain phase has no selected field loan.
        unsafe { self.conn.as_mut() }
            .egress
            .headers
            .discard(self.key)
    }

    pub fn finish(self) -> Result<(), conn::Error> {
        let Self { mut conn, key, .. } = self;
        // SAFETY: this consuming plain phase has no field loan.
        let conn = unsafe { conn.as_mut() };
        let streams = &mut conn.state.active_streams;
        // SAFETY: successful writes change stream::State but leave this exact
        // registry record initialized until this consuming terminal.
        let row = unsafe {
            registry::raw::Transition::selected(&mut streams.store, &mut streams.send_wakes, key)
        };
        if row.get().state == stream::State::Closed {
            row.remove(false)?;
        }
        Ok(())
    }

    pub fn reset<V: event::Evidence>(self, error: numbers::ErrorCode) -> Option<V::Retired> {
        let Self { mut conn, key, .. } = self;
        // SAFETY: this consuming plain phase has no field loan.
        let conn = unsafe { conn.as_mut() };
        let streams = &mut conn.state.active_streams;
        // SAFETY: reset consumes the writer before changing its admitted row.
        let row = unsafe {
            registry::raw::Transition::selected(&mut streams.store, &mut streams.send_wakes, key)
        };
        row.reset(
            error,
            &mut streams.pending_reset,
            &mut streams.reset_count,
            false,
        );
        conn.state.retire_reset::<V>(&mut conn.egress, key)
    }

    pub fn headers<S: field::Source>(
        conn: &'a mut machine::Connection<'d, R, F, C, A, E>,
        key: stream::Key,
        source: S,
        boundary: Boundary,
        released: &mut bool,
    ) -> Result<(Self, Result<ControlFlow<conn::DataBlock>, conn::Error>), conn::Error> {
        let mut root = NonNull::from(conn);
        // SAFETY: this call owns the original exclusive conn loan.
        let selected = unsafe { root.as_mut() }.egress.headers.select(key);
        match selected {
            Some(selected) => {
                drop(source);
                // SAFETY: select issued the sole field loan from this same root.
                let result = unsafe { Self::selected(root, key, selected) };
                if !matches!(&result, Ok((_, Ok(ControlFlow::Break(_))))) {
                    *released = true;
                }
                result
            }
            None => {
                // SAFETY: no selected field loan exists in this arm.
                let conn = unsafe { root.as_mut() };
                if !conn.egress.headers.is_idle() {
                    return Err(conn::Error::HeaderBusy);
                }
                let writer = Self::new(conn, key)?;
                let (writer, result) = match writer.prepare(source, boundary) {
                    Ok(prepared) => prepared.commit(),
                    Err((writer, error)) => (writer, Err(error)),
                };
                let result = match result {
                    Ok(ControlFlow::Continue(())) => Ok(ControlFlow::Continue(())),
                    Ok(ControlFlow::Break(_)) => Ok(ControlFlow::Break(conn::DataBlock::Egress)),
                    Err(error) if error.is_pressure() => {
                        Ok(ControlFlow::Break(conn::DataBlock::Egress))
                    }
                    Err(error) => Err(error),
                };
                Ok((writer, result))
            }
        }
    }

    pub(crate) fn resume(
        conn: &'a mut machine::Connection<'d, R, F, C, A, E>,
        key: stream::Key,
    ) -> Result<(Self, Result<ControlFlow<conn::DataBlock>, conn::Error>), conn::Error> {
        let mut root = NonNull::from(conn);
        // SAFETY: this call owns the original exclusive conn loan.
        let selected = unsafe { root.as_mut() }.egress.headers.select(key);
        match selected {
            Some(selected) => {
                // SAFETY: select issued the sole field loan from this same root.
                unsafe { Self::selected(root, key, selected) }
            }
            None => {
                // SAFETY: no selected field loan exists in this arm.
                unsafe { root.as_mut() }
                    .state
                    .active_streams
                    .store
                    .record_at(key)
                    .ok_or(conn::Error::InactiveStream(key))?;
                Err(conn::Error::HeaderBusy)
            }
        }
    }

    /// # Safety
    /// conn owns the original exclusive loan for 'a, and selected is
    /// its live prepared field for key. No whole-root reference remains live.
    unsafe fn selected(
        conn: NonNull<machine::Connection<'d, R, F, C, A, E>>,
        key: stream::Key,
        selected: NonNull<Encoded>,
    ) -> Result<(Self, Result<ControlFlow<conn::DataBlock>, conn::Error>), conn::Error> {
        // SAFETY: registry state is disjoint from the selected header field.
        let state = unsafe { &*ptr::addr_of!((*conn.as_ptr()).state) };
        if state.active_streams.store.record_at(key).is_none() {
            unsafe {
                headers::Encoder::discard_selected(
                    ptr::addr_of_mut!((*conn.as_ptr()).egress.headers),
                    selected,
                );
            }
            return Err(conn::Error::InactiveStream(key));
        }
        let prepared = Writer {
            conn,
            key: selected,
            loan: PhantomData,
        };
        let (writer, result) = prepared.commit();
        let result = match result {
            Ok(ControlFlow::Continue(())) => Ok(ControlFlow::Continue(())),
            Ok(ControlFlow::Break(_)) => Ok(ControlFlow::Break(conn::DataBlock::Egress)),
            Err(error) => Err(error),
        };
        Ok((writer, result))
    }

    pub fn send_parts(
        &mut self,
        first: &[u8],
        second: &[u8],
        boundary: Boundary,
        max: streams::Limit,
    ) -> Result<ControlFlow<conn::DataBlock, usize>, conn::Error> {
        let parts = layout::Parts::new(first, second);
        let len = first.len() + second.len();
        let key = self.key;
        let machine::Connection {
            state:
                state::State {
                    peer,
                    flow,
                    active_streams: active,
                    ..
                },
            egress,
            ..
        // SAFETY: this plain writer retains the exclusive root without a field loan.
        } = unsafe { self.conn.as_mut() };
        let output = &mut egress.outbound;
        // SAFETY: this is the unchanged row admitted by this exclusive writer.
        let mut row = unsafe {
            registry::raw::Transition::selected(&mut active.store, &mut active.send_wakes, key)
        };
        let record = row.active();
        let Some(room) = output
            .room::<modes::Buffered>()
            .and_then(|room| room.checked_sub(frame::HEADER_LEN))
        else {
            return Ok(ControlFlow::Break(conn::DataBlock::Egress));
        };
        if len != 0 && room == 0 {
            return Ok(ControlFlow::Break(conn::DataBlock::Egress));
        }
        if len != 0 && flow.send_window.available() == 0 {
            return Ok(ControlFlow::Break(conn::DataBlock::ConnectionFlow));
        }
        if len != 0 && record.send_window.available() == 0 {
            return Ok(ControlFlow::Break(conn::DataBlock::StreamFlow));
        }
        let debit = flow::Pair {
            conn: &mut flow.send_window,
            stream: &mut record.send_window,
        }
        .debit_up_to(key, peer.max_frame_size.take(len.min(room).min(max.get())));
        let length = debit.length();
        let written = length.into_usize();
        let boundary = if written == len {
            boundary
        } else {
            Boundary::More
        };
        let next = record
            .state
            .send(stream::Event::Data { boundary })
            .map_err(|error| conn::Error::Transition(key.id(), error))?;
        // SAFETY: debit bounded written by the same two unchanged slices.
        let (first, second) = unsafe { streams::raw::parts(parts, written) };
        let header = layout::Data::wire_header(key.id(), boundary, length);
        output.try_append([&header, first, second])?.commit();
        debit.commit();
        record.state = next;
        Ok(ControlFlow::Continue(written))
    }

    pub fn send_pending<const STAGED: bool, K: Copy, M: life::Mode<K, stream::Key>>(
        &mut self,
        pending: &mut response::raw::Pending<'d>,
        boundary: Boundary,
        owner: &mut owners::Sink<'_, K, M>,
    ) -> Result<ControlFlow<conn::DataBlock, usize>, conn::Error> {
        use o3::buffer::hold::Charge;

        let parent = ptr::from_mut(pending).cast::<u8>();
        let key = self.key;
        let data = match pending {
            response::raw::Pending::Empty => return Ok(ControlFlow::Continue(0)),
            response::raw::Pending::Inline(body) => {
                let outcome =
                    self.send_parts(body.as_slice(), &[], boundary, streams::Limit::QUANTUM)?;
                if let ControlFlow::Continue(written) = outcome {
                    body.advance(written);
                    if M::ENABLED {
                        owner.apply(owner::Effect::new(
                            key,
                            Charge::from_commit(written, 0, 0),
                            owner::Change::StagingReleased(cause::Staging::Buffered),
                        ));
                        owner.copied(
                            key,
                            evidence::Copy {
                                read: written,
                                written,
                                cause: evidence::Cause::Framed,
                            },
                        );
                    }
                    if body.len() == 0 {
                        *pending = response::raw::Pending::Empty;
                    }
                }
                return Ok(outcome);
            }
            response::raw::Pending::Retained(data) => NonNull::from(data),
        };
        // SAFETY: this same parent owns the selected Retained field.
        unsafe {
            if M::ENABLED {
                self.send_source::<STAGED, false, 1, _, _>(
                    data,
                    parent,
                    boundary,
                    streams::Limit::QUANTUM,
                    owner,
                )
            } else {
                self.send_source::<STAGED, false, 0, _, _>(
                    data,
                    parent,
                    boundary,
                    streams::Limit::QUANTUM,
                    owner,
                )
            }
        }
    }

    /// # Safety
    /// data is this same parent's live Some field, selected under one exclusive loan.
    /// No reference into the parent remains live during this call.
    pub(crate) unsafe fn send_data<K: Copy, M: life::Mode<K, stream::Key>>(
        &mut self,
        data: NonNull<segments::raw::Data<'d, (), Infallible>>,
        parent: NonNull<Option<segments::raw::Data<'d, (), Infallible>>>,
        boundary: Boundary,
        owner: &mut owners::Sink<'_, K, M>,
    ) -> Result<ControlFlow<conn::DataBlock, usize>, conn::Error> {
        unsafe {
            if M::ENABLED {
                self.send_source::<false, true, 1, _, _>(
                    data,
                    parent.as_ptr().cast(),
                    boundary,
                    streams::Limit::QUANTUM,
                    owner,
                )
            } else {
                self.send_source::<false, true, 0, _, _>(
                    data,
                    parent.as_ptr().cast(),
                    boundary,
                    streams::Limit::QUANTUM,
                    owner,
                )
            }
        }
    }

    /// # Safety
    /// parent owns data in Some when OPTIONAL, otherwise in response::raw::Pending::Retained.
    /// Its exclusive authority lasts through this call; no reference into it remains.
    unsafe fn send_source<
        const STAGED: bool,
        const OPTIONAL: bool,
        const N: usize,
        K: Copy,
        M: life::Mode<K, stream::Key>,
    >(
        &mut self,
        mut data: NonNull<segments::raw::Data<'d, (), Infallible>>,
        parent: *mut u8,
        boundary: Boundary,
        max: streams::Limit,
        owner: &mut owners::Sink<'_, K, M>,
    ) -> Result<ControlFlow<conn::DataBlock, usize>, conn::Error> {
        use core::num::NonZero;
        use o3::buffer::{Residency as _, hold::Charge};

        const {
            assert!(N <= 1);
        }
        let key = self.key;
        let (whole, copied, len) = {
            let data = unsafe { data.as_ref() };
            let whole = data.len();
            let copied = STAGED && whole.get() <= payloads::Ledger::MAX_MATERIALIZED_TAIL;
            let len = if copied { data.front().len() } else { whole };
            (whole, copied, len)
        };
        let machine::Connection {
            state:
                state::State {
                    peer,
                    flow,
                    active_streams: active,
                    ..
                },
            egress,
            ..
        // SAFETY: this plain writer retains the exclusive root without a field loan.
        } = unsafe { self.conn.as_mut() };
        let output = &mut egress.outbound;
        let window = &mut flow.send_window;
        // SAFETY: this writer owns the original root and its admitted live key.
        let mut row = unsafe {
            registry::raw::Transition::selected(&mut active.store, &mut active.send_wakes, key)
        };
        let frame = peer.max_frame_size;
        let record = row.active();
        let send = &mut record.send_window;
        let room = if copied {
            output.room::<modes::Buffered>()
        } else {
            output.room::<modes::Retained>()
        };
        let Some(room) = room
            .and_then(|room| room.checked_sub(frame::HEADER_LEN))
            .and_then(NonZero::new)
        else {
            return Ok(ControlFlow::Break(conn::DataBlock::Egress));
        };
        let debit = match (flow::Pair {
            conn: window,
            stream: send,
        })
        .debit(key, frame, len, room, max.0)
        {
            ControlFlow::Break(block) => return Ok(ControlFlow::Break(block)),
            ControlFlow::Continue(debit) => debit,
        };
        let amount = debit.length().get();
        let written = amount.get();
        let length = numbers::Length::from(debit.length());
        let boundary = if amount == whole {
            boundary
        } else {
            Boundary::More
        };
        let state = &mut record.state;
        let next = state
            .send(stream::Event::Data { boundary })
            .map_err(|error| conn::Error::Transition(key.id(), error))?;

        if copied {
            let mut released;
            if amount == whole {
                released = [Charge::default(); N];
                {
                    let data = unsafe { data.as_ref() };
                    if N == 1 {
                        let charge = data.charge();
                        for target in &mut released {
                            *target = charge;
                        }
                    }
                    let first = data.front();
                    let (first, second) = unsafe {
                        streams::raw::parts(layout::Parts::new(first.as_ref(), &[]), written)
                    };
                    let header = layout::Data::wire_header(key.id(), boundary, length);
                    output.try_append([&header, first, second])?.commit();
                }
                debit.commit();
                *state = next;
                // SAFETY: this parent selected the live field. Its bytes were
                // committed; no field loan is used after this destruction.
                unsafe {
                    data.as_ptr().drop_in_place();
                    if OPTIONAL {
                        parent
                            .cast::<Option<segments::raw::Data<'d, (), Infallible>>>()
                            .write(None);
                    } else {
                        parent.write(0);
                    }
                }
            } else {
                // SAFETY: the same live source supplied whole and its first span.
                // The debit bounds amount by that span, and written < whole.
                let source = unsafe { data.as_mut().cut::<N>(amount) };
                released = source.released();
                let first = source.as_ref().front();
                let (first, second) = unsafe {
                    streams::raw::parts(layout::Parts::new(first.as_ref(), &[]), written)
                };
                let header = layout::Data::wire_header(key.id(), boundary, length);
                output.try_append([&header, first, second])?.commit();
                debit.commit();
                *state = next;
                source.discard();
            }
            for released in released {
                owner.apply(owner::Effect::new(
                    key,
                    released,
                    owner::Change::StagingReleased(cause::Staging::Buffered),
                ));
                owner.copied(
                    key,
                    evidence::Copy {
                        read: written,
                        written,
                        cause: evidence::Cause::Framed,
                    },
                );
            }
            return Ok(ControlFlow::Continue(written));
        }

        let mut slot;
        let resident;
        let acquired;
        let mark;
        if amount == whole {
            let mut charges = [Charge::default(); N];
            resident = {
                let data = unsafe { data.as_ref() };
                if N == 1 && !STAGED {
                    let charge = data.charge();
                    for target in &mut charges {
                        *target = charge;
                    }
                    charge.resident_bytes
                } else {
                    data.resident()
                }
            };
            acquired = charges;
            output
                .payloads
                .check_charge(resident)
                .map_err(conn::Error::RetainedCharge)?;
            mark = output.head.after(output.bytes.len());
            slot = output
                .payloads
                .try_reserve(u64::from(key.id().into_u32()))
                .map_err(conn::Error::Egress)?;
            // SAFETY: all fallible admissions have succeeded. Move this exact
            // live field to its final vacancy, then publish the parent's absence.
            unsafe {
                slot.body().write(data.as_ptr().read());
                if OPTIONAL {
                    parent
                        .cast::<Option<segments::raw::Data<'d, (), Infallible>>>()
                        .write(None);
                } else {
                    parent.write(0);
                }
            }
        } else {
            // SAFETY: the original debit proves 0 < written < whole; data stayed
            // exclusively borrowed and unchanged through both admissions.
            let source = unsafe { data.as_mut().cut::<N>(amount) };
            resident = source.resident();
            output
                .payloads
                .check_charge(resident)
                .map_err(conn::Error::RetainedCharge)?;
            mark = output.head.after(output.bytes.len());
            slot = output
                .payloads
                .try_reserve(u64::from(key.id().into_u32()))
                .map_err(conn::Error::Egress)?;
            acquired = if STAGED {
                source.split()
            } else {
                source.charges()
            };
            // SAFETY: the vacant output field is disjoint from the source loan.
            // Every failure in write leaves this field uninitialized.
            source
                .write(unsafe { slot.body() })
                .map_err(conn::Error::Segments)?;
        }
        let header = layout::Data::wire_header(key.id(), boundary, length);
        let credit = debit.reserve();
        *state = next;
        // SAFETY: either branch initialized the final body after exact admission.
        // The same output account and source-derived totals remain borrowed.
        unsafe {
            slot.publish_data(
                mark,
                header,
                payloads::Inline::EMPTY,
                credit,
                amount,
                resident,
            )
        };
        for acquired in acquired {
            let cause = if STAGED {
                cause::Acquire::Split
            } else {
                cause::Acquire::StreamChunk
            };
            owner.apply(owner::Effect::new(
                key,
                acquired,
                owner::Change::StagingAcquired(cause),
            ));
        }
        Ok(ControlFlow::Continue(written))
    }

    pub fn try_parts(
        conn: &'a mut machine::Connection<'d, R, F, C, A, E>,
        key: stream::Key,
        prefix: &[u8],
        body: &mut Shared,
        offset: usize,
        boundary: Boundary,
    ) -> Result<ControlFlow<conn::DataBlock, usize>, conn::Error> {
        use crate::{
            conn::outputs::{modes, payloads},
            flow,
            frame::{self, layout},
        };
        use core::num::NonZero;
        use o3::buffer::{self, hold, segments};

        let body = buffer::raw::Input::from(body)
            .try_tail(offset)
            .map_err(|error| {
                let (required, actual) = error.into_parts();
                conn::Error::DataRange {
                    offset: required.get(),
                    prefix: prefix.len(),
                    body: actual,
                }
            })?;
        let total = prefix.len() + body.as_parts().1.1;
        let max = if prefix.len() > payloads::INLINE_PREFIX {
            streams::Limit(NonZero::<usize>::MIN.saturating_add(payloads::INLINE_PREFIX - 1))
        } else {
            streams::Limit::QUANTUM
        };
        let mut writer = Self::new(conn, key)?;
        let written = {
            let machine::Connection {
                state:
                    state::State {
                        peer,
                        flow,
                        active_streams: active,
                        ..
                    },
                egress,
                ..
            // SAFETY: this plain writer has no selected field loan.
            } = unsafe { writer.conn.as_mut() };
            // SAFETY: the writer retains the original admitted row.
            let mut row = unsafe {
                registry::raw::Transition::selected(&mut active.store, &mut active.send_wakes, key)
            };
            let record = row.active();
            let output = &mut egress.outbound;
            let Some(room) = output
                .room::<modes::Retained>()
                .and_then(|room| room.checked_sub(frame::HEADER_LEN))
            else {
                return Ok(ControlFlow::Break(conn::DataBlock::Egress));
            };
            if total != 0 && room == 0 {
                return Ok(ControlFlow::Break(conn::DataBlock::Egress));
            }
            if total != 0 && flow.send_window.available() == 0 {
                return Ok(ControlFlow::Break(conn::DataBlock::ConnectionFlow));
            }
            if total != 0 && record.send_window.available() == 0 {
                return Ok(ControlFlow::Break(conn::DataBlock::StreamFlow));
            }
            let debit = flow::Pair {
                conn: &mut flow.send_window,
                stream: &mut record.send_window,
            }
            .debit_up_to(
                key,
                peer.max_frame_size.take(total.min(room).min(max.get())),
            );
            let length = debit.length();
            let written = length.into_usize();
            let boundary = if written == total {
                boundary
            } else {
                Boundary::More
            };
            let next = record
                .state
                .send(stream::Event::Data { boundary })
                .map_err(|error| conn::Error::Transition(key.id(), error))?;
            let head = written.min(prefix.len());
            let used = written - head;
            let resident =
                hold::Charge::from_owner(used, buffer::Residency::resident(&body)).resident_bytes;
            output
                .payloads
                .check_charge(resident)
                .map_err(conn::Error::RetainedCharge)?;
            let mark = output.head.after(output.bytes.len());
            let mut slot = output
                .payloads
                .try_reserve(u64::from(key.id().into_u32()))
                .map_err(conn::Error::Egress)?;
            let header = layout::Data::wire_header(key.id(), boundary, length);
            let inline = payloads::Inline::prefix(prefix, head);
            match body.try_prefix(used).map_err(conn::Error::Retain)? {
                Some(body) => {
                    let body_len = body.len();
                    unsafe { slot.body() }.write(segments::raw::Data::from(storage::NonEmpty::<
                        Shared<resident::State<'d>>,
                    >::from(
                        body
                    )));
                    let credit = debit.reserve();
                    record.state = next;
                    unsafe { slot.publish_data(mark, header, inline, credit, body_len, resident) };
                }
                None => {
                    let credit = debit.reserve();
                    record.state = next;
                    unsafe { slot.publish_prefix(mark, header, inline, credit) };
                }
            }
            written
        };
        writer.finish()?;
        Ok(ControlFlow::Continue(written))
    }
}

impl<'a, 'd, R, F, C, A, E> Writer<'a, 'd, R, F, C, A, E, NonNull<Encoded>>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage + Into<Shared<resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    pub(crate) fn commit(
        self,
    ) -> (
        Writer<'a, 'd, R, F, C, A, E>,
        Result<ControlFlow<outputs::Full>, conn::Error>,
    ) {
        // SAFETY: this phase owns the sole selected field loan.
        let key = unsafe { self.key.as_ref() }.stream();
        let result = unsafe {
            headers::Encoder::commit_selected(
                ptr::addr_of_mut!((*self.conn.as_ptr()).egress.headers),
                &mut *ptr::addr_of_mut!((*self.conn.as_ptr()).egress.outbound),
                self.key,
            )
        };
        let mut writer = Writer {
            conn: self.conn,
            key,
            loan: PhantomData,
        };
        let result = match result {
            Ok(ControlFlow::Continue(send)) => {
                // SAFETY: publication ended the selected field loan. This writer
                // still owns the original admitted registry row.
                let streams = &mut unsafe { writer.conn.as_mut() }.state.active_streams;
                let mut row = unsafe {
                    registry::raw::Transition::selected(
                        &mut streams.store,
                        &mut streams.send_wakes,
                        key,
                    )
                };
                let state = &mut row.active().state;
                *state = send.apply(*state);
                Ok(ControlFlow::Continue(()))
            }
            Ok(ControlFlow::Break(full)) => Ok(ControlFlow::Break(full)),
            Err(error) => Err(error),
        };
        (writer, result)
    }

    pub(crate) fn discard(self) -> Writer<'a, 'd, R, F, C, A, E> {
        // SAFETY: this phase owns the sole selected field loan.
        let key = unsafe { self.key.as_ref() }.stream();
        unsafe {
            headers::Encoder::discard_selected(
                ptr::addr_of_mut!((*self.conn.as_ptr()).egress.headers),
                self.key,
            );
        }
        Writer {
            conn: self.conn,
            key,
            loan: PhantomData,
        }
    }
}

impl<'a, 'd, R, F, C, A, E> TryFrom<(&'a mut machine::Connection<'d, R, F, C, A, E>, stream::Key)>
    for Writer<'a, 'd, R, F, C, A, E>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage + Into<Shared<resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    type Error = conn::Error;

    fn try_from(
        (conn, key): (&'a mut machine::Connection<'d, R, F, C, A, E>, stream::Key),
    ) -> Result<Self, Self::Error> {
        if !conn.egress.headers.is_idle() {
            return Err(conn::Error::HeaderBusy);
        }
        Self::new(conn, key)
    }
}
