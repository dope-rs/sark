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
                egress::{NonEmpty, exec},
                slot::types::CloseGate,
            },
            listener::{
                conn,
                conn::write::{self, End, body, error},
                handler,
                handler::failures,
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
    wire::{self, recv},
};
use sark_http::{
    h1::head::response::Server,
    payload::{
        fixed,
        response::{Encode, bounded, dispatch, status::Code},
    },
};

use crate::common::fields;

pub const PREFIX: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\nA";

struct Overflow;

impl bounded::Body for Overflow {
    fn max_len(&self) -> usize {
        usize::MAX
    }
}

impl Encode for Overflow {
    fn encode<W>(self, _: &mut W) -> Result<(), consume::Error>
    where
        W: Sink<Error = consume::Error>,
    {
        Ok(())
    }
}

pub enum Error {
    Input(pump::Reject),
    Output(error::Admission),
    Storage(storage::AllocError),
    Empty(storage::Zero),
    Header(consume::Error),
    Prepare(body::Failure),
    Admit(body::Error),
    Content,
    Closing,
    Pending,
    Charge,
    Bytes,
    Bound(Option<body::Failure>),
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
    input: recv::Buffer,
    pending: Option<NonEmpty<Content<'d>, bound::AtMost<0>>>,
}

type Native<'a, 'w, 'd, ID> =
    conn::Ctx<'a, 'w, 'd, ID, Identity, Content<'d>, (), exec::Guaranteed<bound::AtMost<0>>>;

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
        let reason = slot::raw::Vacant::new(&mut storage).insert((reason, ()));
        match native.try_send(reason, driver) {
            Ok(()) => {
                native.close_after();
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
                    native.close_after();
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
            recv::append(&mut state.input, pump::Operation::Append, chunk.as_ref())
                .map_err(Error::Input)?;
            return Ok(receive::Outcome::Continue);
        }
        let input = if state.input.is_empty() {
            chunk.as_ref()
        } else {
            recv::append(&mut state.input, pump::Operation::Append, chunk.as_ref())
                .map_err(Error::Input)?;
            state.input.as_ref()
        };
        let suffix = input == b"D";
        if !(suffix || input == b"AB" || input == b"C" || input == b"O") {
            return Err(Error::Content);
        }
        let mut storage = MaybeUninit::uninit();
        let mut output =
            write::raw::Output::try_new(&mut native, driver, &mut storage).map_err(Error::Output)?;
        self.facts.routed.set(self.facts.routed.get() + 1);
        if input == b"C" {
            let body = storage::NonEmpty::try_new(
                storage::Shared::try_copy(b"bound-owner").map_err(Error::Storage)?,
            )
            .map_err(Rejected::discard)
            .map_err(Error::Empty)?;
            let output = write::raw::Output::stage(output, body);
            let (output, _, charge) = write::raw::Output::measure(output);
            if self.facts.failure.replace(Some(charge)).is_some() {
                return Err(Error::Charge);
            }
            self.facts.checks[4].set(self.facts.checks[4].get() + 1);
            let cause = match write::raw::Output::try_publish(output, (), End::Open) {
                Ok(()) => return Err(Error::Bound(None)),
                Err(cause) => cause,
            };
            if !matches!(cause, body::Failure::Bound { maximum: 0, .. }) {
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
        if input == b"O" {
            use sark_h1::wire::{
                output::{self, Encoder, Headers, Mode, Written},
                response,
            };
            let result = dispatch::Transaction::<dispatch::Never>::encoded::<false, Code>(
                Encoder::<_, _, _, _, false> {
                    native: output,
                    date: Headers {
                        value: Some(fields::DATE),
                        server: Server::Include,
                        response: fields::RESPONSE,
                    },
                    mode: Mode::<()>::Plain,
                    id: None,
                    capture: &mut (),
                    stream: (),
                },
                Code::OK,
                (),
                Overflow,
            );
            let Written::Rejected(next, cause) = result else {
                return Err(Error::Overflow(None));
            };
            output = next;
            if !matches!(
                cause,
                wire::Failure::Output(output::Error::Wire(response::Error::PlanOverflow {
                    current: 108,
                    added: usize::MAX,
                }))
            ) {
                return Err(Error::Overflow(Some(cause)));
            }
            if output.get_mut().header().into_mut() != PREFIX {
                return Err(Error::Bytes);
            }
        }
        if suffix {
            let result = Tracker::fail_after(0, || {
                recv::append(&mut state.input, pump::Operation::Append, b"A")
            });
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
        write::raw::Output::finish(output, End::Open);
        state.input.clear();
        self.facts.rejected.set(self.facts.rejected.get() + 1);
        state.pending = Some(
            body::prepare::<_, bound::AtMost<0>>(Content::Fixed(fixed::Body::new(self.reason)))
                .map_err(Rejected::discard)
                .map_err(Error::Prepare)?,
        );
        while native.work().permit().is_some() {
            self.facts.permits.set(self.facts.permits.get() + 1);
        }
        if self.close_early {
            native.close_after();
        }
        self.finish(state, &mut native, driver);
        Ok(receive::Outcome::Continue)
    }
}

impl<'w, 'a: 'd, 'd: 'w, ID: route::Identity> handler::Application<'w, 'd, ID> for App<'a> {
    type Conn = Connection<'d>;
    type Build = Infallible;
    type Wire = Identity;
    type WireFailure = failures::Close;
    type Egress = Content<'d>;
    type EgressTag = ();
    type EgressMode = exec::Guaranteed<bound::AtMost<0>>;
    type Input = receive::Coupled;
    const NOTIFY: bool = true;

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        Ok(Connection::default())
    }

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn activate(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        mut native: Native<'_, 'w, 'd, ID>,
        driver: &mut driver::Local<'d>,
    ) {
        self.get_mut().finish(state, &mut native, driver);
    }

    fn close(self: Pin<&mut Self>, state: &mut Self::Conn, _: conn::Id<'d, ID>) {
        if state.pending.is_some() {
            self.facts.record(Error::Pending);
        }
        self.facts.checks[2].set(self.facts.checks[2].get() + 1);
        self.facts.closed.hit();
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

    fn send(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        mut native: Native<'_, 'w, 'd, ID>,
        driver: &mut driver::Local<'d>,
    ) {
        self.get_mut().finish(state, &mut native, driver);
    }

    fn retired(
        self: Pin<&mut Self>,
        state: &mut Connection<'d>,
        native: conn::Retired<'_, 'd, ID>,
    ) {
        if state.pending.is_some() {
            self.facts.record(Error::Pending);
        }
        let matches = match self.facts.failure.get() {
            None => native.failure().is_none(),
            Some(expected) => {
                matches!(native.failure(), Some(conn::Failure::Write(
                    body::Failure::Bound { charge, maximum }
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
