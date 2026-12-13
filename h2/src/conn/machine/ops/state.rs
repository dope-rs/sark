use core::{marker, mem::replace};

use o3::{depot::capacity::Count, mem::slot};
use sark_core::http::field::metadata::section::Policy;

use sark_core::{
    life::session,
    manifold::{
        schedule,
        stream::{Boundary, Section},
    },
};

use crate::block::{Initial, Plan};
use crate::{
    Endpoint,
    conn::{
        self, config, event,
        ingress::{events, input},
        machine::ops,
        outputs::{self, transfer::Tail},
        registry::{self, history, states},
    },
    flow,
    frame::{self, layout, numbers, payload},
    stream,
};

pub struct State<R: Initial> {
    pub(in crate::conn::machine) local: config::Settings<Count>,
    pub(in crate::conn::machine) peer: config::Settings,
    pub(in crate::conn::machine) flow: Flow,
    pub(in crate::conn::machine) lifecycle: Lifecycle<R>,
    pub(in crate::conn::machine) active_streams: states::Streams<R>,
    pub(in crate::conn::machine) stream_history: history::History<R>,
}

impl<R: Initial> State<R> {
    pub fn local(&self) -> &config::Settings<Count> {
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

    pub fn streams(&self) -> &registry::Store<R> {
        &self.active_streams.store
    }

    pub(in crate::conn) fn new(config: &config::Validated<R>, streams: states::Streams<R>) -> Self {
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
                acked: false,
                goaway: None,
                peer_reset_count: Reset::ZERO,
            },
            active_streams: streams,
            stream_history: history::History::new(),
        }
    }

    pub(in crate::conn) fn poll_wake(&mut self) -> Option<schedule::Wake<crate::Key>> {
        if matches!(self.flow.take_wake(), ops::Opened::Ready) {
            return Some(schedule::Wake::Connection);
        }
        self.active_streams.poll_wake().map(schedule::Wake::Stream)
    }

    pub(crate) fn commit_write(&mut self, (credit, tail): (Option<flow::Reserved>, Tail<'_>)) {
        if let Some(credit) = credit {
            self.accept_write(credit);
        }
        tail.retry(&mut self.active_streams);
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
        let stream = active
            .store
            .active_mut(key)
            .map(|record| &mut record.send_window);
        flow.cancel(credit, stream);
    }

    /// Finishes a reset already committed through the original registry entry.
    pub(in crate::conn::machine) fn finish_reset<'d, P: Policy, E: event::Evidence>(
        &mut self,
        egress: &mut outputs::Egress<'d>,
        key: crate::Key,
        error: numbers::ErrorCode,
        notify: Option<events::Reset<'_, 'd, P, E, R>>,
    ) -> Result<(), conn::Error> {
        let mut retired = None;
        self.retire_reset::<E>(egress, key, &mut retired);
        if let Some(notify) = notify {
            notify.commit(key, error, retired);
        }
        egress.outbound.check()?;
        Ok(())
    }

    pub(in crate::conn) fn retire_reset<E: event::Evidence>(
        &mut self,
        egress: &mut outputs::Egress<'_>,
        key: crate::Key,
        retired: &mut Option<E::Retired>,
    ) {
        egress.retire::<E>(key.id(), &mut self.flow, retired);
        egress.outbound.tail().flush(self.active_streams.resets());
    }

    pub(in crate::conn::machine) fn receive<'a, 'd, C, P: Policy, E, I>(
        &mut self,
        header: layout::Header,
        input: &'a mut I,
        event: slot::Vacant<'a, event::Event<'d, R, P, E>, (), slot::Tagged>,
        egress: &mut outputs::Egress<'d>,
    ) -> Result<(), conn::Error>
    where
        C: session::Storage,
        E: event::Evidence,
        I: input::Source<'d, C>,
    {
        let proof = header.try_stream().map_err(conn::Error::ParseError)?;
        let (start, len) = input.unpadded(header)?;
        let content = start..start + len;
        let flow = header.length;
        let id = proof.get();
        let boundary = header.boundary();
        let total = frame::HEADER_LEN + flow.into_usize();

        let base = self.local.initial_window_size;
        let Self {
            flow: windows,
            active_streams: active,
            stream_history: history,
            lifecycle: phase,
            ..
        } = self;
        let target = windows.recv_window_target;
        let recv = &mut windows.recv_window;

        let mut entry = match states::Transition::find(&mut active.store, history, proof) {
            Ok(entry) => entry,
            Err(history::Past::Idle) => {
                return input
                    .prepare(total)?
                    .reject(conn::Error::Protocol(conn::Protocol::Idle(id)));
            }
            Err(history::Past::Closed) => {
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
        let (key, record) = entry.parts();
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
        let next = next.and_then(|next| {
            record
                .content
                .receive(record.remaining, len, matches!(boundary, Boundary::End))
                .map(|left| (next, left))
                .map_err(numbers::ErrorCode::from)
        });
        let conn = match flow::Endpoint::receive_data(recv, flow, target) {
            Ok(conn) => conn,
            Err(error) => return input.prepare(total)?.reject(error.into()),
        };
        let next = next.and_then(|(next, left)| {
            flow::Endpoint::new(
                &mut record.recv_window,
                base,
                (base / 2).max(1),
                flow,
                boundary,
                !phase.is_acked(),
            )
            .map(|stream| (next, left, stream))
            .map_err(|cause| conn::Error::Receive(cause).code())
        });
        let (next, left, stream) = match next {
            Ok(next) => next,
            Err(error) => {
                let frame = input.prepare(total)?;
                egress
                    .outbound
                    .data_control(proof, conn.bump(), None, Some(error))?;
                conn.commit();
                frame.commit();
                let mut retired = None;
                egress.retire::<E>(id, windows, &mut retired);
                events::Reset::new(event, None).commit(key, error, retired);
                entry.remove(matches!(Endpoint::of::<R>(), Endpoint::Server));
                return Ok(());
            }
        };
        let data = input.prepare_data(event, content.start, content.len(), total)?;
        let conn_up = conn.bump();
        let peer_up = stream.bump();
        if conn_up.is_some() || peer_up.is_some() {
            egress
                .outbound
                .data_control(proof, conn_up, peer_up, None)?;
        }
        data.event.insert(event::Event::Data {
            stream_id: key,
            data: data.payload,
            boundary,
        });
        conn.commit();
        stream.commit();
        record.state = next;
        record.remaining = left;
        if matches!(boundary, Boundary::End) && matches!(Endpoint::of::<R>(), Endpoint::Server) {
            record.queue_end();
        }
        data.frame.commit();
        if next == stream::State::Closed {
            entry.remove(false);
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

    pub(in crate::conn) fn cancel(
        &mut self,
        credit: flow::Reserved,
        stream: Option<&mut flow::Window>,
    ) {
        let blocked = self.send_window.available() == 0;
        credit.cancel(&mut self.send_window, stream);
        if blocked && self.send_window.available() != 0 {
            self.mark_open();
        }
    }

    pub(in crate::conn::machine) fn mark_open(&mut self) {
        self.opened = ops::Opened::Ready;
    }

    fn take_wake(&mut self) -> ops::Opened {
        replace(&mut self.opened, ops::Opened::Idle)
    }
}

struct GoAway {
    last: stream::Id,
    error: numbers::ErrorCode,
}

pub struct Lifecycle<R: Initial> {
    role: marker::PhantomData<R>,
    phase: Phase,
    acked: bool,
    goaway: Option<GoAway>,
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
pub(in crate::conn::machine) struct Reset(u8);

impl Reset {
    const ZERO: Self = Self(0);

    pub(in crate::conn::machine) fn next(self) -> Result<Self, conn::Error> {
        let actual = self.0 + 1;
        if u32::from(actual) > conn::MAX_PEER_RESETS_PER_CONNECTION {
            return Err(conn::Error::RapidReset {
                actual: actual.into(),
                limit: conn::MAX_PEER_RESETS_PER_CONNECTION,
            });
        }
        Ok(Self(actual))
    }
}

impl<R: Initial> Lifecycle<R> {
    pub fn goaway(&self) -> Option<numbers::ErrorCode> {
        self.goaway.as_ref().map(|value| value.error)
    }

    pub(in crate::conn::machine) fn receive<
        'd,
        C: session::Storage,
        F: Policy,
        E: event::Evidence,
    >(
        &mut self,
        parsed: payload::GoAway<'_>,
        input: &impl input::Source<'d, C>,
        start: usize,
        len: usize,
    ) -> Result<event::Event<'d, R, F, E>, conn::Error> {
        let last = parsed.last();
        if let Some(previous) = &self.goaway
            && last > previous.last
        {
            return Err(conn::Error::Protocol(conn::Protocol::GoAway {
                last: previous.last,
                actual: last,
            }));
        }
        let debug = input.retain_data(start, len)?;
        let value = self.goaway.insert(GoAway {
            last,
            error: parsed.error(),
        });
        Ok(event::Event::GoAway {
            last_stream_id: value.last,
            error: value.error,
            debug,
        })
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
    assert!(conn::MAX_PEER_RESETS_PER_CONNECTION < u8::MAX as u32);
    assert!(size_of::<Phase>() == size_of::<bool>());
    assert!(size_of::<Lifecycle<Plan>>() == 3 * size_of::<u32>());
};
