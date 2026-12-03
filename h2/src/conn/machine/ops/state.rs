use core::{marker, mem};

use sark_core::{
    life::session,
    manifold::{
        schedule,
        stream::{Boundary, Section},
    },
};

use crate::{
    Endpoint,
    conn::{
        self, config, event,
        ingress::{events, input},
        machine::ops,
        outputs::{self, transfer::Tail},
        registry::{self, history},
    },
    flow,
    frame::{self, layout, numbers},
    stream,
};

pub struct State<R: crate::Role> {
    pub(in crate::conn::machine) local: config::Settings,
    pub(in crate::conn::machine) peer: config::Settings,
    pub(in crate::conn::machine) flow: Flow,
    pub(in crate::conn::machine) lifecycle: Lifecycle<R>,
    pub(in crate::conn::machine) active_streams: registry::raw::Streams<R>,
    pub(in crate::conn::machine) stream_history: history::History<R>,
}

impl<R: crate::Role> State<R> {
    pub fn local(&self) -> &config::Settings {
        &self.local
    }

    pub fn peer(&self) -> &config::Settings {
        &self.peer
    }

    pub fn flow(&self) -> &Flow {
        &self.flow
    }

    pub fn lifecycle(&self) -> &Lifecycle<R> {
        &self.lifecycle
    }

    pub fn streams(&self) -> &registry::raw::Store<R> {
        &self.active_streams.store
    }

    pub(in crate::conn) fn new(
        config: &config::Validated<R>,
        streams: registry::raw::Streams<R>,
    ) -> Self {
        let local = config.local;
        let recv = config.recv_window_target;
        let mut peer = config::Settings::DEFAULT;
        match crate::Endpoint::of::<R>() {
            Endpoint::Client => peer.enable_push = config::Push::Disabled,
            Endpoint::Server => {}
        }
        Self {
            local,
            peer,
            flow: Flow::new(recv),
            lifecycle: Lifecycle {
                role: marker::PhantomData,
                phase: Phase::Open,
                queued: false,
                acked: false,
                goaway_received: None,
                peer_reset_count: Reset::ZERO,
            },
            active_streams: streams,
            stream_history: history::History::new(),
        }
    }

    pub(in crate::conn) fn poll_wake(&mut self) -> Option<schedule::Wake<stream::Key>> {
        if matches!(self.flow.take_wake(), ops::Opened::Ready) {
            return Some(schedule::Wake::Connection);
        }
        self.active_streams.poll_wake().map(schedule::Wake::Stream)
    }

    pub(crate) fn commit_write(&mut self, (credit, mut tail): (Option<flow::Reserved>, Tail<'_>)) {
        if let Some(credit) = credit {
            self.accept_write(credit);
        }
        self.flush_resets(&mut tail);
    }

    pub(crate) fn accept_write(&mut self, credit: flow::Reserved) {
        let key = credit.stream();
        let Self {
            flow,
            active_streams: active,
            ..
        } = self;
        let stream = active
            .store
            .active_mut(key)
            .map(|record| &mut record.send_window);
        credit.accept(&mut flow.send_window, stream);
    }

    pub(in crate::conn) fn cancel_flow(&mut self, credit: flow::Reserved) {
        let key = credit.stream();
        let Self {
            flow,
            active_streams: active,
            ..
        } = self;
        let blocked = flow.send_window.available() == 0;
        let stream = active
            .store
            .active_mut(key)
            .map(|record| &mut record.send_window);
        credit.cancel(&mut flow.send_window, stream);
        if blocked && flow.send_window.available() != 0 {
            flow.mark_open();
        }
    }

    /// Drains a subset of the ledger's admitted byte totals and bounded record count.
    pub(in crate::conn::machine) fn retire_write<'d, E>(
        &mut self,
        egress: &mut outputs::Egress<'d>,
        id: stream::Id,
    ) -> Option<E::Retired>
    where
        E: event::Evidence,
    {
        if let Some(key) = egress.headers.pending()
            && key.id() == id
        {
            let _ = egress.headers.discard(key);
        }
        egress.outbound.payloads.retire::<R, E>(id, self)
    }

    /// Closes an active stream after its wire reset has committed.
    pub(in crate::conn::machine) fn retire<'d, E: event::Evidence>(
        &mut self,
        egress: &mut outputs::Egress<'d>,
        key: stream::Key,
    ) -> Option<E::Retired> {
        let retired = self.retire_write::<E>(egress, key.id());
        self.active_streams
            .remove_key(key, self.lifecycle.is_queued());
        retired
    }

    pub(in crate::conn::machine) fn retire_reset<'d, E: event::Evidence>(
        &mut self,
        egress: &mut outputs::Egress<'d>,
        key: stream::Key,
    ) -> Option<E::Retired> {
        let retired = self.retire_write::<E>(egress, key.id());
        self.flush_resets(&mut egress.outbound);
        retired
    }

    /// Finishes a reset already committed through the original registry entry.
    pub(in crate::conn::machine) fn finish_reset<'d, S, B, E: event::Evidence>(
        &mut self,
        egress: &mut outputs::Egress<'d>,
        key: stream::Key,
        error: numbers::ErrorCode,
        notify: Option<events::Reset<'_, 'd, S, B, E, R>>,
    ) -> Result<(), conn::Error> {
        let retired = self.retire_reset::<E>(egress, key);
        let outbound = &mut egress.outbound;
        if let Some(notify) = notify {
            notify.commit(key, error, retired);
        }
        outbound.check()?;
        Ok(())
    }

    pub(in crate::conn) fn flush_resets<T: outputs::Reset + ?Sized>(&mut self, outbound: &mut T) {
        while let Some(reset) = registry::raw::Pending::new(&mut self.active_streams) {
            let stream = reset.key();
            match outbound.write(stream, reset.error()) {
                Ok(()) => {}
                Err(
                    outputs::Full::Append(_)
                    | outputs::Full::Barrier
                    | outputs::Full::Payloads { .. }
                    | outputs::Full::Bytes { .. },
                ) => {
                    outbound.set_barrier(outputs::Barrier::Blocked);
                    return;
                }
            }
            reset.commit();
        }
        outbound.set_barrier(outputs::Barrier::Open);
    }

    pub(in crate::conn::machine) fn receive<'d, C, S, B, E, I>(
        &mut self,
        header: layout::Header,
        input: &mut I,
        events: &mut events::Events<'d, R, S, B, E>,
        egress: &mut outputs::Egress<'d>,
    ) -> Result<(), conn::Error>
    where
        C: session::Storage,
        E: event::Evidence,
        I: input::Source<'d, C>,
    {
        use numbers::Flags;

        let proof = header.try_stream().map_err(conn::Error::ParseError)?;
        let (start, len) = input.unpadded(header)?;
        let content = start..start + len;
        let flow = header.length;
        let id = proof.get();
        let boundary = if header.flags.contains(Flags::END_STREAM) {
            Boundary::End
        } else {
            Boundary::More
        };
        let total = frame::HEADER_LEN + flow.into_usize();

        let target = self.flow.recv_window_target;
        let base = self.local.initial_window_size;
        let Self {
            flow: Flow {
                recv_window: recv, ..
            },
            active_streams: active,
            stream_history: history,
            lifecycle: life,
            ..
        } = &mut *self;

        let (key, record) = match active.store.lookup(history, proof) {
            registry::raw::Lookup::Active(key, record) => (key, record),
            registry::raw::Lookup::Class(history::Past::Idle) => {
                return input
                    .prepare(total)?
                    .reject(conn::Error::Protocol(conn::Protocol::Idle(id)));
            }
            registry::raw::Lookup::Class(history::Past::Closed) => {
                let receive = match flow::Endpoint::receive_data(recv, flow, target) {
                    Ok(receive) => receive,
                    Err(error) => {
                        return input.prepare(total)?.reject(conn::Error::from(error));
                    }
                };
                let frame = input.prepare(total)?;
                egress.outbound.data_control(
                    proof,
                    receive.bump(),
                    None,
                    Some(numbers::ErrorCode::StreamClosed),
                )?;
                receive.commit();
                frame.commit();
                return Ok(());
            }
        };
        let next = match record.state.recv(stream::Event::Data { boundary }) {
            Ok(next) if matches!(record.section(), Section::Trailing) => Ok(next),
            Ok(_) => Err(numbers::ErrorCode::ProtocolError),
            Err(stream::Error::StreamClosed { .. }) => Err(numbers::ErrorCode::StreamClosed),
            Err(error @ stream::Error::Protocol { .. }) => {
                return input
                    .prepare(total)?
                    .reject(conn::Error::Transition(id, error));
            }
        };
        let next = match next {
            Ok(next) => match record.content.receive(
                record.remaining,
                len,
                matches!(boundary, Boundary::End),
            ) {
                Ok(left) => Ok((next, left)),
                Err(error) => Err(numbers::ErrorCode::from(error)),
            },
            Err(error) => Err(error),
        };
        let (next, left) = match next {
            Ok(next) => next,
            Err(error) => {
                let receive = match flow::Endpoint::receive_data(recv, flow, target) {
                    Ok(receive) => receive,
                    Err(error) => {
                        return input.prepare(total)?.reject(conn::Error::from(error));
                    }
                };
                let reset = events.vacant()?;
                let frame = input.prepare(total)?;
                egress
                    .outbound
                    .data_control(proof, receive.bump(), None, Some(error))?;
                receive.commit();
                frame.commit();
                let retired = self.retire::<E>(egress, key);
                events::Reset::new(reset, None).commit(key, error, retired);
                return Ok(());
            }
        };
        let conn = match flow::Endpoint::receive_data(recv, flow, target) {
            Ok(conn) => conn,
            Err(error) => {
                return input.prepare(total)?.reject(conn::Error::Receive(error));
            }
        };
        let stream = match flow::Endpoint::new(
            &mut record.recv_window,
            base,
            (base / 2).max(1),
            flow,
            boundary,
        ) {
            Ok(stream) => stream,
            Err(cause) => {
                let reset = events.vacant()?;
                let frame = input.prepare(total)?;
                let error = conn::Error::Receive(cause).code();
                egress
                    .outbound
                    .data_control(proof, conn.bump(), None, Some(error))?;
                conn.commit();
                frame.commit();
                let retired = self.retire::<E>(egress, key);
                events::Reset::new(reset, None).commit(key, error, retired);
                return Ok(());
            }
        };
        let data = input.prepare_data(events, content.start, content.len(), total)?;
        let conn_up = conn.bump();
        let peer_up = stream.bump();
        if conn_up.is_some() || peer_up.is_some() {
            egress
                .outbound
                .data_control(proof, conn_up, peer_up, None)?;
        }
        conn.commit();
        stream.commit();
        record.state = next;
        record.remaining = left;
        if matches!(boundary, Boundary::End) && life.is_queued() {
            unsafe { record.queue_end() };
        }
        data.frame.commit();
        data.event.push_back(event::Event::Data {
            stream_id: key,
            data: data.payload,
            boundary,
        });
        if next == stream::State::Closed {
            active.remove_key(key, false);
        }
        Ok(())
    }
}

pub struct Flow {
    pub(in crate::conn::machine) send_window: flow::Window,
    pub(in crate::conn::machine) recv_window: u32,
    pub(in crate::conn::machine) recv_window_target: flow::Target,
    opened: ops::Opened,
}

impl Flow {
    pub fn send_window(&self) -> flow::Window {
        self.send_window
    }

    pub fn recv_window(&self) -> flow::Window {
        flow::Window::with(self.recv_window as i32)
    }

    fn new(recv: flow::Target) -> Self {
        Self {
            send_window: flow::Window::new(),
            recv_window: recv.initial(),
            recv_window_target: recv,
            opened: ops::Opened::Idle,
        }
    }

    pub(in crate::conn::machine) fn mark_open(&mut self) {
        self.opened = ops::Opened::Ready;
    }

    fn take_wake(&mut self) -> ops::Opened {
        mem::replace(&mut self.opened, ops::Opened::Idle)
    }
}

pub struct Lifecycle<R: crate::Role> {
    role: marker::PhantomData<R>,
    phase: Phase,
    queued: bool,
    acked: bool,
    pub(in crate::conn::machine) goaway_received: Option<numbers::ErrorCode>,
    pub(in crate::conn::machine) peer_reset_count: Reset,
}

#[repr(u8)]
enum Phase {
    Closing,
    Draining,
    Open,
}

#[repr(transparent)]
#[derive(Clone, Copy)]
pub(in crate::conn::machine) struct Reset(u32);

impl Reset {
    const ZERO: Self = Self(0);

    pub(in crate::conn::machine) fn next(self) -> Result<Self, conn::Error> {
        let actual = self.0 + 1;
        if actual > conn::MAX_PEER_RESETS_PER_CONNECTION {
            return Err(conn::Error::RapidReset {
                actual,
                limit: conn::MAX_PEER_RESETS_PER_CONNECTION,
            });
        }
        Ok(Self(actual))
    }
}

impl Lifecycle<crate::ServerRole> {
    pub(in crate::conn::machine) fn queue_events(&mut self) {
        self.queued = true;
    }
}

impl<R: crate::Role> Lifecycle<R> {
    pub fn goaway(&self) -> Option<numbers::ErrorCode> {
        self.goaway_received
    }

    pub(in crate::conn::machine) fn is_queued(&self) -> bool {
        matches!(crate::Endpoint::of::<R>(), Endpoint::Server) && self.queued
    }

    pub fn is_goaway(&self) -> bool {
        !matches!(self.phase, Phase::Open)
    }

    pub(in crate::conn::machine) fn mark_goaway(&mut self, shutdown: ops::Shutdown) {
        self.phase = match shutdown {
            ops::Shutdown::Immediate => Phase::Closing,
            ops::Shutdown::Drain => Phase::Draining,
        };
    }

    pub fn is_draining(&self) -> bool {
        matches!(self.phase, Phase::Draining)
    }

    pub fn is_closing(&self) -> bool {
        matches!(self.phase, Phase::Closing)
    }

    pub(in crate::conn::machine) fn finish_drain(&mut self) -> ops::Drain {
        if !self.is_draining() {
            return ops::Drain::Pending;
        }
        self.phase = Phase::Closing;
        ops::Drain::Complete
    }

    pub(in crate::conn::machine) fn is_acked(&self) -> bool {
        self.acked
    }

    pub(in crate::conn::machine) fn mark_acked(&mut self) {
        self.acked = true;
    }
}

const _: () = {
    assert!(mem::size_of::<Phase>() == mem::size_of::<bool>());
    assert!(mem::size_of::<Lifecycle<crate::ServerRole>>() == 3 * mem::size_of::<u32>());
};
