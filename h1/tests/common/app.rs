use dope::manifold::network::listener::native;
use o3::buffer::bytes::window::Snapshot;
use std::{cell::Cell, convert::Infallible, mem::MaybeUninit, pin::Pin, ptr};

use dope::{
    core::{
        driver::Seed,
        driver::{self, route},
    },
    manifold::{
        app::receive,
        network::{
            conn::{
                Stated,
                egress::{self, NonEmpty, exec},
                slot::types::CloseGate,
            },
            listener::{
                conn,
                conn::write::{self, End, body, error},
                handler::{self, events, failures},
            },
            wire::Identity,
        },
    },
};
use dope_test::{alloc::Tracker, harness::signals::Gate};
use o3::{
    buffer::{
        bytes::TryRetain,
        hold,
        resident::bound,
        storage,
        write::{Sink, consume},
    },
    mem::{Rejected, slot},
};
use sark_core::manifold::Content;
use sark_h1::{
    pump,
    wire::{self, recv::BODY_CAPACITY},
};
use sark_http::payload::{
    fixed,
    response::{Encode, bounded, dispatch, encoded, status::Code},
};

use crate::common::{GROUP, fields};

pub const PREFIX: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\nA";
pub const PADDED: &[u8] = b"HTTP/1.1 200 OK\r\n\
x-first: one\r\nx-second:  two\r\n\
Content-Length: 00000000000000000001\r\n\
Date: Mon, 01 Jan 2026 00:00:00 GMT\r\n\r\nB";

struct Bounded<const LIMIT: usize>;

impl<const LIMIT: usize> bounded::Body for Bounded<LIMIT> {
    fn prepare(self) -> impl encoded::raw::Prepared {
        (LIMIT, self)
    }
}

impl<const LIMIT: usize> Encode for Bounded<LIMIT> {
    fn encode<W>(self, out: &mut W) -> Result<(), consume::Error>
    where
        W: Sink<Error = consume::Error>,
    {
        out.write_slice(b"B")
    }
}

pub enum Error {
    Input(pump::Reject),
    Output(error::Admission),
    Storage(storage::AllocError),
    Empty(storage::Zero),
    Header(consume::Error),
    Prepare(egress::Failure),
    Admit(body::Error),
    Content,
    Closing,
    Pending,
    Charge,
    Bytes,
    Bound(Option<egress::Failure>),
    Overflow(Option<wire::Failure>),
    Suffix(Result<(), pump::Reject>),
    Retired,
}

#[derive(Default)]
pub struct Facts {
    pub routed: Cell<usize>,
    pub rejected: Cell<usize>,
    pub permits: Cell<usize>,
    pub closed: Gate,
    pub failure: Cell<Option<hold::Charge>>,
    pub output: Cell<Option<*const u8>>,
    pub checks: [Cell<usize>; 7],
    pub error: Cell<Option<Error>>,
}

impl Facts {
    fn record(&self, cause: Error) {
        self.error.set(self.error.take().or(Some(cause)));
    }
}

#[derive(Default)]
pub struct Connection<'d> {
    input: Snapshot<BODY_CAPACITY>,
    pending: Option<NonEmpty<Content<'d>, bound::AtMost<0>>>,
}

type Native<'a, 'w, 'd, ID> = conn::Ctx<
    'a,
    'w,
    'd,
    conn::Bundle<'d, ID, Identity, Content<'d>, (), exec::Guaranteed<bound::AtMost<0>>>,
>;

pub struct App<'a> {
    pub reason: &'a [u8],
    pub facts: &'a Facts,
    pub close_early: bool,
}

impl<'a> App<'a> {
    fn finish<'d, ID: route::Identity>(
        &mut self,
        state: &mut Connection<'d>,
        native: &mut Native<'_, '_, 'd, ID>,
        driver: &mut driver::Local<'d>,
    ) where
        'a: 'd,
    {
        let Some(reason) = state.pending.take() else {
            return;
        };
        let mut storage = MaybeUninit::uninit();
        let reason = slot::Vacant::new(&mut storage).insert((reason, ()));
        match native.try_send(reason, driver) {
            Ok(()) => {
                native.close_after(Stated::Handler);
                if !native.control().is_closing() {
                    self.facts.record(Error::Closing);
                }
                self.facts.checks[1].set(self.facts.checks[1].get() + 1);
            }
            Err(rejected) => {
                let (reason, cause) = rejected.into_parts();
                if !matches!(cause, body::Error::Deferred(_)) {
                    drop(reason);
                    self.facts.record(Error::Admit(cause));
                    native.close_after(Stated::Handler);
                    return;
                }
                let (reason, ()) = reason.into_inner();
                if !matches!(
                    reason.as_inner(),
                    Content::Fixed(body) if ptr::eq(body.as_slice(), self.reason)
                ) {
                    self.facts.record(Error::Content);
                }
                state.pending = Some(reason);
                if native.control().is_closing() != self.close_early {
                    self.facts.record(Error::Closing);
                }
                self.facts.checks[0].set(self.facts.checks[0].get() + 1);
            }
        }
    }

    fn try_receive<'w, 'd: 'w, ID: route::Identity, R: TryRetain>(
        &mut self,
        state: &mut Connection<'d>,
        mut native: Native<'_, 'w, 'd, ID>,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> Result<receive::Outcome, Error>
    where
        'a: 'd,
    {
        if state.input.is_empty() && chunk.as_ref() == b"A" {
            pump::Operation::Append
                .write(&mut state.input, chunk.as_ref())
                .map_err(Error::Input)?;
            return Ok(receive::Outcome::Continue);
        }
        let input = if state.input.is_empty() {
            chunk.as_ref()
        } else {
            pump::Operation::Append
                .write(&mut state.input, chunk.as_ref())
                .map_err(Error::Input)?;
            state.input.as_ref()
        };
        let suffix = input == b"D";
        if !(suffix || input == b"AB" || input == b"C" || input == b"O" || input == b"P") {
            return Err(Error::Content);
        }
        let mut storage = MaybeUninit::uninit();
        let mut output = write::raw::Turn::try_admit::<true>(&mut native, driver, &mut storage)
            .map_err(Error::Output)?;
        self.facts.routed.set(self.facts.routed.get() + 1);
        if input == b"C" {
            let body = storage::NonEmpty::try_new(
                storage::Shared::try_copy(b"bound-owner").map_err(Error::Storage)?,
            )
            .map_err(Rejected::discard)
            .map_err(Error::Empty)?;
            let output = write::raw::Turn::stage(output, body);
            let (output, _, charge) = write::raw::Staged::measure(output);
            if self.facts.failure.replace(Some(charge)).is_some() {
                return Err(Error::Charge);
            }
            self.facts.checks[4].set(self.facts.checks[4].get() + 1);
            let cause = match write::raw::Staged::try_publish(output, (), End::Open) {
                Ok(()) => return Err(Error::Bound(None)),
                Err(cause) => cause,
            };
            if !matches!(cause, egress::Failure::Bound { maximum: 0, .. }) {
                return Err(Error::Bound(Some(cause)));
            }
            self.facts.checks[5].set(self.facts.checks[5].get() + 1);
            self.facts.rejected.set(self.facts.rejected.get() + 1);
            native.reject(conn::Failure::Write(cause));
            self.facts.checks[3].set(self.facts.checks[3].get() + 1);
            return Ok(receive::Outcome::CloseAfter);
        }
        {
            let mut writer = output.get_mut().header();
            writer.write_slice(PREFIX).map_err(Error::Header)?;
            let bytes = writer.into_mut();
            if bytes != PREFIX {
                return Err(Error::Bytes);
            }
            if let Some(previous) = self.facts.output.replace(Some(bytes.as_ptr()))
                && previous != bytes.as_ptr()
            {
                return Err(Error::Bytes);
            }
        }
        if input == b"O" || input == b"P" {
            use sark_h1::{
                session::Admitted,
                wire::{
                    output::{self, Encoder, Headers},
                    response,
                },
            };
            let encoder = Encoder::<_, _, _, _, _, false> {
                native: Admitted::new(output.get_mut()),
                date: Headers::<()>::new(fields::DATE, fields::RESPONSE),
                gzip: None::<&mut ()>,
                id: None,
                capture: &mut (),
                stream: (),
            };
            if input == b"P" {
                let output::raw::Written::Inline =
                    dispatch::Transaction::<dispatch::Never>::encoded::<false, Code>(
                        encoder,
                        Code::OK,
                        GROUP,
                        Bounded::<1>,
                    )
                else {
                    return Err(Error::Bytes);
                };
            } else {
                let cause = match dispatch::Transaction::<dispatch::Never>::encoded::<false, Code>(
                    encoder,
                    Code::OK,
                    (),
                    Bounded::<{ usize::MAX }>,
                ) {
                    output::raw::Written::Rejected(cause) => cause,
                    _ => return Err(Error::Overflow(None)),
                };
                if !matches!(
                    cause,
                    wire::Failure::Output(output::Error::Wire(response::Error::PlanOverflow {
                        current: 94,
                        added: usize::MAX,
                    }))
                ) {
                    return Err(Error::Overflow(Some(cause)));
                }
                if output.get_mut().header().into_mut() != PREFIX {
                    return Err(Error::Bytes);
                }
            }
        }
        if suffix {
            let result =
                Tracker::fail_after(0, || pump::Operation::Append.write(&mut state.input, b"A"));
            if !matches!(
                result,
                Err(pump::Reject::Exhausted {
                    operation: pump::Operation::Append,
                    cause: o3::alloc::Exhausted,
                })
            ) {
                return Err(Error::Suffix(result));
            }
            self.facts.rejected.set(self.facts.rejected.get() + 1);
            drop(output);
            return Ok(receive::Outcome::CloseAfter);
        }
        drop(write::raw::Turn::finish(output, End::Open));
        state.input.clear();
        self.facts.rejected.set(self.facts.rejected.get() + 1);
        state.pending = Some(
            NonEmpty::<_, bound::AtMost<0>>::try_bound(Content::Fixed(fixed::Body::new(
                self.reason,
            )))
            .map_err(Rejected::discard)
            .map_err(Error::Prepare)?,
        );
        while native.work().permit().is_some() {
            self.facts.permits.set(self.facts.permits.get() + 1);
        }
        if self.close_early {
            native.close_after(Stated::Handler);
        }
        self.finish(state, &mut native, driver);
        Ok(receive::Outcome::Continue)
    }
}

impl<'w, 'a: 'd, 'd: 'w, ID: route::Identity> handler::Application<'w, 'd, ID> for App<'a> {
    type Conn = Connection<'d>;
    type Build = Infallible;
    type Wire = Identity;
    type Native = native::Fixed;
    type WireFailure = failures::Close;
    type Activity = events::Enabled;
    type Closing = events::Enabled;
    type Egress = Content<'d>;
    type EgressTag = ();
    type EgressMode = exec::Guaranteed<bound::AtMost<0>>;
    type Input = receive::Delivery<receive::Borrowed, false, true>;
    type Peer = ();
    const NOTIFY: bool = true;

    fn connection(self: Pin<&Self>, _: &Seed, (): (), _: &()) -> Result<Self::Conn, Self::Build> {
        Ok(Connection::default())
    }

    fn close_gate(
        self: Pin<&Self>,
        state: &Self::Conn,
        _: conn::Ref<'_, 'w, 'd, ID, Identity>,
    ) -> CloseGate {
        if state.pending.is_some() {
            CloseGate::Deferred
        } else {
            CloseGate::Immediate
        }
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        native: Native<'_, 'w, 'd, ID>,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> receive::Outcome
    where
        'w: 'call,
    {
        let this = self.get_mut();
        match this.try_receive(state, native, chunk, driver) {
            Ok(outcome) => outcome,
            Err(cause) => {
                this.facts.record(cause);
                receive::Outcome::CloseAfter
            }
        }
    }
}

impl<'w, 'a: 'd, 'd: 'w, ID: route::Identity> events::Activity<'w, 'd, ID, Self> for App<'a> {
    fn wake(
        self: Pin<&mut Self>,
        state: &mut Connection<'d>,
        mut native: Native<'_, 'w, 'd, ID>,
        driver: &mut driver::Local<'d>,
        reason: events::Wake,
    ) {
        if let events::Wake::Activate | events::Wake::Sent = reason {
            self.get_mut().finish(state, &mut native, driver);
        }
    }
}

impl<'w, 'a: 'd, 'd: 'w, ID: route::Identity> events::Closing<'w, 'd, ID, Self> for App<'a> {
    fn closing(self: Pin<&mut Self>, state: &mut Connection<'d>, end: events::End<'_, 'd, ID>) {
        match end {
            events::End::Closing { .. } => {
                if state.pending.is_some() {
                    self.facts.record(Error::Pending);
                }
                self.facts.checks[2].set(self.facts.checks[2].get() + 1);
                self.facts.closed.hit();
            }
            events::End::Retired(native) => {
                if state.pending.is_some() {
                    self.facts.record(Error::Pending);
                }
                let matches = match self.facts.failure.get() {
                    None => native.failure().is_none(),
                    Some(expected) => {
                        matches!(native.failure(), Some(conn::Failure::Write(
                            egress::Failure::Bound { charge, maximum }
                        )) if charge.bytes().get() == expected.logical_bytes
                            && charge.resident().get() == expected.resident_bytes && *maximum == 0)
                            && self.facts.rejected.get() == 1
                    }
                };
                if !matches {
                    self.facts.record(Error::Retired);
                }
                self.facts.checks[6].set(self.facts.checks[6].get() + 1);
            }
        }
    }
}
