use std::{convert, mem, pin};

use dope::core::{driver, driver::route::Identity, random::Seed};
use dope::manifold::{
    app::receive,
    network::{
        connection::{egress, slot::types::CloseGate},
        listener::{conn, handler},
        wire,
    },
    timing,
};
use handler::{failures, retire, send};
use o3::buffer::{bytes, storage, write::Sink as _};
use conn::write::{self, body, error};

pub(super) mod frames;
use frames::Frames;
mod opening;
pub(super) mod session;
mod sink;
pub use sink::Sink;

use crate::server::{self, ConnState, Phase, WS_MAX_ACC, output::Output};

type Ctx<'a, 'w, 'd, ID> =
    conn::Ctx<'a, 'w, 'd, ID, wire::Identity, storage::Shared, (), egress::exec::Fallible>;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Commit {
    Committed,
    Deferred,
    Closed,
}

#[pin_project::pin_project]
pub struct App<H: Sink> {
    user: H,
    path: String,
    limit: usize,
    max_message_size: usize,
    temp: Vec<u8>,
}

impl<'d, ID: Identity, H: Sink> handler::Application<'d, ID> for App<H> {
    type Conn = ConnState;
    type Build = convert::Infallible;
    type Wire = wire::Identity;
    type WireFailure = failures::Close;
    type Retirement = retire::Close;
    type Egress = storage::Shared;
    type EgressTag = ();
    type EgressMode = egress::exec::Fallible;
    type Input = receive::Coupled;
    type Send = send::Run;

    fn connection(self: pin::Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        Ok(ConnState::new(self.max_message_size))
    }

    fn build_failed(self: pin::Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn timing(&self) -> handler::Timing {
        // Upgrade admission uses the connection-establishment budget, not established idle time.
        handler::Timing::timeout(<timing::Throughput as timing::Policy>::CONNECT_DEADLINE.get())
    }

    fn accept(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: Ctx<'_, '_, 'd, ID>,
    ) -> receive::Outcome {
        use conn::deadline::Error;

        let now = conn.work().clock().now();
        let error = match conn.try_ensure_deadline(now) {
            Ok(()) => return receive::Outcome::Continue,
            Err(Error::Disabled) => server::Error::OpenTimerDisabled,
            Err(Error::Sealed) => server::Error::OpenTimerSealed,
            Err(Error::Overflow(error)) => server::Error::OpenTimerRange {
                now: error.origin(),
                window: error.duration(),
            },
        };
        self.user.failed(error);
        Self::close(state, &mut conn);
        receive::Outcome::CloseAfter
    }

    fn timeout(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        _: Ctx<'_, '_, 'd, ID>,
        _: &mut driver::Context<'_, 'd>,
    ) -> handler::Timeout<'d> {
        if matches!(state.phase, Phase::Handshake | Phase::Opening) {
            self.user.failed(server::Error::OpenTimeout);
        }
        state.acc.clear();
        state.phase = Phase::Closed;
        handler::Timeout::Discard
    }

    fn close_gate(
        self: pin::Pin<&Self>,
        state: &Self::Conn,
        _: conn::Ref<'_, '_, 'd, ID, Self::Wire>,
    ) -> CloseGate {
        if state.pending.is_some()
            || matches!(
                state.phase,
                Phase::OpeningRejected | Phase::MessageTooBig | Phase::Rejected(_)
            )
            || (state.eof
                && matches!(state.phase, Phase::Handshake | Phase::Opening | Phase::Active)
                && !state.acc.is_empty())
        {
            CloseGate::Deferred
        } else {
            CloseGate::Immediate
        }
    }

    fn eof(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: Ctx<'_, '_, 'd, ID>,
        _: receive::End,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        state.eof = true;
        self.get_mut().pump(state, &mut conn, driver);
    }

    fn activate(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: Ctx<'_, '_, 'd, ID>,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        self.get_mut().pump(state, &mut conn, driver);
    }
}

impl<'d, ID: Identity, H: Sink> handler::Borrowed<'d, ID> for App<H> {
    fn chunk<R: bytes::TryRetain>(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: Ctx<'_, '_, 'd, ID>,
        chunk: R,
        driver: &mut driver::Context<'_, 'd>,
    ) -> receive::Outcome {
        self.get_mut().chunk(state, conn, chunk, driver)
    }
}

impl<'d, ID: Identity, H: Sink> send::Drive<'d, ID> for App<H> {
    fn send(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: Ctx<'_, '_, 'd, ID>,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        self.get_mut().pump(state, &mut conn, driver);
    }
}

impl<H: Sink> App<H> {
    pub fn new(user: H, path: String, limit: usize, max_message_size: usize) -> Self {
        Self {
            user,
            path,
            limit: limit.min(server::WS_MAX_FRAME),
            max_message_size,
            temp: Vec::new(),
        }
    }

    fn chunk<'d, ID: Identity, R: bytes::TryRetain>(
        &mut self,
        state: &mut ConnState,
        mut conn: Ctx<'_, '_, 'd, ID>,
        chunk: R,
        driver: &mut driver::Context<'_, 'd>,
    ) -> receive::Outcome {
        use receive::Outcome;
        match state.phase {
            Phase::Closed => return Outcome::Continue,
            Phase::OpeningRejected | Phase::MessageTooBig | Phase::Rejected(_) => {
                self.pump(state, &mut conn, driver);
                return Outcome::Continue;
            }
            Phase::Handshake | Phase::Opening | Phase::Active => {}
        }
        let chunk = chunk.as_ref();
        if state.phase == Phase::Handshake && state.acc.is_empty() && chunk.len() <= WS_MAX_ACC {
            match conn.pending_output() {
                egress::Pending::Present => {}
                egress::Pending::Absent => match opening::admit(&self.path, chunk) {
                    Ok(None) => {
                        if let Err(error) = state.acc.write_slice(chunk) {
                            self.user.failed(server::Error::Allocate(error));
                            Self::close(state, &mut conn);
                            return Outcome::CloseAfter;
                        }
                        return Outcome::Continue;
                    }
                    Err(error) => {
                        self.user.failed(error);
                        state.phase = Phase::OpeningRejected;
                        state.acc.clear();
                        return match self.try_reject(state, &mut conn, driver) {
                            Commit::Committed | Commit::Closed => Outcome::CloseAfter,
                            Commit::Deferred => Outcome::Continue,
                        };
                    }
                    Ok(Some((tail, accept, opening))) => {
                        state.phase = Phase::Opening;
                        match self.try_direct(state, &mut conn, tail, Some((opening, &accept)), driver) {
                            Commit::Committed => {
                                conn.cancel_deadline();
                                return Outcome::Continue;
                            }
                            Commit::Closed => return Outcome::CloseAfter,
                            Commit::Deferred => {}
                        }
                    }
                },
            }
        }

        if state.phase == Phase::Active
            && state.pending.is_none()
            && state.acc.is_empty()
            && chunk.len() <= WS_MAX_ACC
        {
            match conn.pending_output() {
                egress::Pending::Present => {}
                egress::Pending::Absent => match self.try_direct(state, &mut conn, chunk, None, driver) {
                    Commit::Committed => return Outcome::Continue,
                    Commit::Closed => return Outcome::CloseAfter,
                    Commit::Deferred => {}
                },
            }
        }

        if state.phase == Phase::Handshake
            && let Err(error) = opening::check(state, chunk)
        {
            self.user.failed(error);
            Self::close(state, &mut conn);
            return Outcome::CloseAfter;
        }

        if !Frames::new(&self.user, self.limit).append(state, chunk)
            && state.phase == Phase::Closed
        {
            Self::close(state, &mut conn);
            return Outcome::CloseAfter;
        }

        self.pump(state, &mut conn, driver);
        Outcome::Continue
    }

    fn try_direct<'d, ID: Identity>(
        &mut self,
        state: &mut ConnState,
        conn: &mut Ctx<'_, '_, 'd, ID>,
        chunk: &[u8],
        accept: Option<(server::Opening<'_>, &[u8; 28])>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Commit {
        let cause = 'admit: {
            let mut native_slot = mem::MaybeUninit::uninit();
            let mut native = match conn.try_prefix(driver, &mut native_slot) {
                Ok(native) => native,
                Err(cause) => break 'admit cause,
            };
            let mut out = Output::new(native.get_mut().header());
            if let Some((opening, accept)) = accept {
                state.phase = match opening::upgrade(&self.user, opening, &mut out.response, accept) {
                    Ok(phase) => phase,
                    Err(error) => {
                        self.user.failed(server::Error::Capacity(error));
                        Phase::Closed
                    }
                };
            }
            if state.phase == Phase::Active {
                state.phase = Frames::new(&self.user, self.limit).chunk(&mut self.temp, state, chunk, &mut out);
            }
            if !out.finish(state, &self.user) {
                native.get_mut().truncate(0);
            }
            let end = if state.phase == Phase::Closed && state.pending.is_none() {
                write::End::Close
            } else {
                write::End::Open
            };
            write::Output::finish(native, end);
            return match Self::send_pending(state, conn, driver) {
                Commit::Committed | Commit::Deferred => Commit::Committed,
                Commit::Closed => Commit::Closed,
            };
        };
        Self::rejected(state, conn, cause)
    }

    fn try_reject<'d, ID: Identity>(
        &self,
        state: &mut ConnState,
        conn: &mut Ctx<'_, '_, 'd, ID>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Commit {
        let cause = 'admit: {
            let mut native_slot = mem::MaybeUninit::uninit();
            let mut native = match conn.try_prefix(driver, &mut native_slot) {
                Ok(native) => native,
                Err(cause) => break 'admit cause,
            };
            {
                let mut out = server::Response::new(native.get_mut().header());
                if let Err(error) = out.put_raw(server::Response::REJECTION) {
                    self.user.failed(server::Error::Capacity(error));
                }
            }
            state.phase = Phase::Closed;
            write::Output::finish(native, write::End::Close);
            return Commit::Committed;
        };
        Self::rejected(state, conn, cause)
    }

    fn pump<'d, ID: Identity>(
        &self,
        state: &mut ConnState,
        conn: &mut Ctx<'_, '_, 'd, ID>,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        if Self::send_pending(state, conn, driver) != Commit::Committed {
            return;
        }
        if state.phase == Phase::OpeningRejected {
            self.try_reject(state, conn, driver);
            return;
        }
        let opening = matches!(state.phase, Phase::Handshake | Phase::Opening);
        let cause = 'admit: {
            let mut native_slot = mem::MaybeUninit::uninit();
            let mut native = match conn.try_prefix(driver, &mut native_slot) {
                Ok(native) => native,
                Err(cause) => break 'admit cause,
            };
            let mut out = Output::new(native.get_mut().header());
            if state.phase == Phase::Opening
                && let Err(error) = opening::drive(&self.path, state, &mut out.response, &self.user)
            {
                self.user.failed(server::Error::Capacity(error));
                state.phase = Phase::Closed;
            }
            Frames::new(&self.user, self.limit).pump(state, &mut out);
            if !out.finish(state, &self.user) {
                native.get_mut().truncate(0);
            }
            let end = if state.phase == Phase::Closed && state.pending.is_none() {
                write::End::Close
            } else {
                write::End::Open
            };
            write::Output::finish(native, end);
            if opening && !matches!(state.phase, Phase::Handshake | Phase::Opening) {
                conn.cancel_deadline();
            }
            Self::send_pending(state, conn, driver);
            return;
        };
        if Self::rejected(state, conn, cause) == Commit::Closed && opening {
            conn.cancel_deadline();
        }
    }

    fn rejected<'d, ID: Identity>(
        state: &mut ConnState,
        conn: &mut Ctx<'_, '_, 'd, ID>,
        cause: error::Admission,
    ) -> Commit {
        match cause {
            error::Admission::Deferred(_) => Commit::Deferred,
            error::Admission::Closed => {
                Self::close(state, conn);
                Commit::Closed
            }
            error::Admission::Rejected(cause) => {
                state.phase = Phase::Closed;
                conn.reject_write(body::Failure::Capacity(cause));
                Commit::Closed
            }
        }
    }

    fn close<'d, ID: Identity>(state: &mut ConnState, conn: &mut Ctx<'_, '_, 'd, ID>) {
        state.phase = Phase::Closed;
        conn.close_after();
    }
}

mod raw {
    use std::ptr;
    use o3::mem::slot;
    use super::*;

    impl<H: Sink> App<H> {
        pub(super) fn send_pending<'d, ID: Identity>(
            state: &mut ConnState,
            conn: &mut Ctx<'_, '_, 'd, ID>,
            driver: &mut driver::Context<'_, 'd>,
        ) -> Commit {
            let pending = ptr::from_mut(&mut state.pending);
            // SAFETY: this pointer retains the sole pending field loan through admission.
            if let Some(value) = unsafe { &mut *pending } {
                // SAFETY: the matched Some initializes this exact field. No state access
                // occurs until admit returns the same loan or consumes it.
                let value = unsafe {
                    slot::Vacant::new(&mut *ptr::from_mut(value).cast::<mem::MaybeUninit<_>>())
                        .assume_init()
                };
                match conn.admit(value, driver) {
                    Ok(()) => {
                        // SAFETY: admission consumed the field; retire only its old Option.
                        unsafe { pending.write(None) };
                    }
                    Err(rejected) => {
                        let (value, cause) = rejected.into_parts();
                        let cause = match cause {
                            body::Error::Deferred(_) => {
                                // The unchanged field's destruction stays with the Option.
                                mem::forget(value);
                                return Commit::Deferred;
                            }
                            body::Error::Closed => {
                                drop(value);
                                // SAFETY: the exact field was dropped; retire its old tag.
                                unsafe { pending.write(None) };
                                Self::close(state, conn);
                                return Commit::Closed;
                            }
                            body::Error::Rejected(cause) => body::Failure::Capacity(cause),
                            body::Error::Unavailable(cause) => body::Failure::Reserve(cause),
                        };
                        drop(value);
                        // SAFETY: the exact field was dropped; retire its old tag.
                        unsafe { pending.write(None) };
                        state.phase = Phase::Closed;
                        conn.reject_write(cause);
                        return Commit::Closed;
                    }
                }
            }
            if state.eof
                && state.acc.is_empty()
                && !matches!(
                    state.phase,
                    Phase::OpeningRejected | Phase::MessageTooBig | Phase::Rejected(_)
                )
            {
                state.phase = Phase::Closed;
            }
            if state.phase == Phase::Closed {
                conn.close_after();
                Commit::Closed
            } else {
                Commit::Committed
            }
        }
    }
}
