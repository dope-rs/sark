use std::{cell::Cell, convert::Infallible, mem::MaybeUninit, pin::Pin, ptr};

use dope::{
    core::{driver::{self, route}, random},
    manifold::{
        app::receive,
        network::{
            connection::{egress::{NonEmpty, exec}, slot::types::CloseGate},
            listener::{conn, handler, handler::{failures, retire, send}},
            wire::Identity,
        },
    },
};
use dope_test::{alloc::Tracker, harness::signals::Gate};
use o3::{
    buffer::{bytes::TryRetain, hold, resident, resident::bound, storage, write::Sink as _},
    mem::slot,
};
use sark_core::manifold::{Bytes, Content};
use sark_h1::{pump, wire::recv};
use sark_http::payload::fixed;

pub const PREFIX: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\nA";

#[derive(Default)]
pub struct Facts {
    pub routed: Cell<usize>,
    pub rejected: Cell<usize>,
    pub deferred: Cell<usize>,
    pub committed: Cell<usize>,
    pub released: Cell<usize>,
    pub permits: Cell<usize>,
    pub closed: Gate,
    pub failure: Cell<Option<hold::Charge>>,
    pub output: Cell<Option<*const u8>>,
    pub checks: [Cell<usize>; 7],
}

#[derive(Default)]
pub struct Connection<'d> {
    input: recv::Buffer,
    pending: Option<NonEmpty<Content<'d>, bound::AtMost<0>>>,
}

type Native<'a, 'w, 'd: 'w, ID: route::Identity> =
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
        driver: &mut driver::Context<'_, 'd>,
    ) where
        'a: 'd,
    {
        let Some(reason) = state.pending.take() else { return };
        let mut storage = MaybeUninit::uninit();
        let reason = slot::Vacant::new(&mut storage).insert((reason, ()));
        match native.admit(reason, driver) {
            Ok(()) => {
                native.close_after();
                assert!(native.is_closing());
                self.facts.checks[1].set(self.facts.checks[1].get() + 1);
                self.facts.committed.set(self.facts.committed.get() + 1);
            }
            Err(rejected) => {
                let (reason, cause) = rejected.into_parts();
                assert!(matches!(cause, conn::write::body::Error::Deferred(_)));
                let (reason, ()) = reason.into_inner();
                assert!(matches!(
                    reason.as_inner(),
                    Content::Left(Bytes::Fixed(body)) if ptr::eq(body.as_slice(), self.reason)
                ));
                state.pending = Some(reason);
                assert_eq!(native.is_closing(), self.close_early);
                self.facts.checks[0].set(self.facts.checks[0].get() + 1);
                self.facts.deferred.set(self.facts.deferred.get() + 1);
            }
        }
    }
}

impl<'a: 'd, 'd, ID: route::Identity> handler::Application<'d, ID> for App<'a> {
    type Conn = Connection<'d>;
    type Build = Infallible;
    type Wire = Identity;
    type WireFailure = failures::Close;
    type Retirement = Retirement;
    type Egress = Content<'d>;
    type EgressTag = ();
    type EgressMode = exec::Guaranteed<bound::AtMost<0>>;
    type Input = receive::Coupled;
    type Send = send::Run;

    fn connection(self: Pin<&Self>, _: &random::Seed) -> Result<Self::Conn, Self::Build> {
        Ok(Connection::default())
    }

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn activate(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        mut native: Native<'_, '_, 'd, ID>,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        self.get_mut().finish(state, &mut native, driver);
    }

    fn close(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        _: conn::Id<'d, ID>,
    ) {
        assert!(state.pending.is_none());
        self.facts.checks[2].set(self.facts.checks[2].get() + 1);
        self.facts.closed.hit();
    }

    fn close_gate(
        self: Pin<&Self>,
        state: &Self::Conn,
        _: conn::Ref<'_, '_, 'd, ID, Identity>,
    ) -> CloseGate {
        if state.pending.is_some() { CloseGate::Deferred } else { CloseGate::Immediate }
    }
}

impl<'a: 'd, 'd, ID: route::Identity> handler::Borrowed<'d, ID> for App<'a> {
    fn chunk<R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        mut native: Native<'_, '_, 'd, ID>,
        chunk: R,
        driver: &mut driver::Context<'_, 'd>,
    ) -> receive::Outcome {
        let this = self.get_mut();
        if state.input.is_empty() && chunk.as_ref() == b"A" {
            recv::append(&mut state.input, pump::Operation::Append, chunk.as_ref())
                .expect("input prefix");
            return receive::Outcome::Continue;
        }
        let input = if state.input.is_empty() {
            chunk.as_ref()
        } else {
            recv::append(&mut state.input, pump::Operation::Append, chunk.as_ref())
                .expect("input continuation");
            state.input.as_slice()
        };
        let rejected_suffix = input == b"D";
        assert!(rejected_suffix || input == b"AB" || input == b"C");
        let bounded = input == b"C";
        let mut storage = MaybeUninit::uninit();
        let mut output = native.try_output(driver, &mut storage).expect("native output");
        this.facts.routed.set(this.facts.routed.get() + 1);
        if bounded {
            let body = resident::Shared::from(
                storage::Shared::try_copy(b"bound-owner").expect("retained owner"),
            );
            let output = conn::write::Output::stage(output, Content::Left(Bytes::Retained(body)));
            let (output, charge) = conn::write::Output::measure_observed(output);
            assert!(this.facts.failure.replace(Some(charge)).is_none());
            this.facts.checks[4].set(this.facts.checks[4].get() + 1);
            let cause = conn::write::Output::try_publish(output, (), conn::write::End::Open)
                .expect_err("resident bound");
            assert!(matches!(cause, conn::write::body::Failure::Bound { maximum: 0, .. }));
            this.facts.checks[5].set(this.facts.checks[5].get() + 1);
            this.facts.rejected.set(this.facts.rejected.get() + 1);
            native.reject_write(cause);
            this.facts.checks[3].set(this.facts.checks[3].get() + 1);
            return receive::Outcome::CloseAfter;
        }
        {
            let mut writer = output.get_mut().header();
            writer.write_slice(PREFIX).expect("header capacity");
            let bytes = writer.into_mut();
            assert_eq!(bytes, PREFIX);
            if let Some(previous) = this.facts.output.replace(Some(bytes.as_ptr())) {
                assert_eq!(previous, bytes.as_ptr());
            }
        }
        if rejected_suffix {
            let result = Tracker::fail_after(0, || {
                recv::append(&mut state.input, pump::Operation::Append, b"A")
            });
            assert!(matches!(result, Err(pump::Reject::Exhausted {
                operation: pump::Operation::Append,
                cause: o3::alloc::Exhausted,
            })));
            this.facts.rejected.set(this.facts.rejected.get() + 1);
            drop(output);
            return receive::Outcome::CloseAfter;
        }
        conn::write::Output::finish(output, conn::write::End::Open);
        state.input.clear();
        this.facts.rejected.set(this.facts.rejected.get() + 1);
        state.pending = Some(
            conn::write::body::prepare::<_, bound::AtMost<0>>(
                Content::Left(Bytes::Fixed(fixed::Body::new(this.reason))),
            ).ok().expect("nonempty borrowed reason"),
        );
        while native.work().permit().is_some() {
            this.facts.permits.set(this.facts.permits.get() + 1);
        }
        if this.close_early { native.close_after(); }
        this.finish(state, &mut native, driver);
        receive::Outcome::Continue
    }
}

impl<'a: 'd, 'd, ID: route::Identity> send::Drive<'d, ID> for App<'a> {
    fn send(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        mut native: Native<'_, '_, 'd, ID>,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        self.get_mut().finish(state, &mut native, driver);
    }
}

pub struct Retirement;

impl<'a: 'd, 'd, ID: route::Identity> retire::Policy<'d, App<'a>, ID> for Retirement {
    fn select() -> Option<Self> { Some(Self) }

    fn retire(
        self,
        app: Pin<&mut App<'a>>,
        state: &mut Connection<'d>,
        native: conn::Retired<'_, 'd, ID>,
    ) {
        assert!(state.pending.is_none());
        match app.facts.failure.get() {
            None => assert!(native.failure().is_none()),
            Some(expected) => {
                assert!(matches!(native.failure(), Some(conn::Failure::Write(
                    conn::write::body::Failure::Bound { charge, maximum }
                )) if charge.bytes().get() == expected.logical_bytes
                    && charge.resident().get() == expected.resident_bytes && *maximum == 0));
                assert_eq!(app.facts.rejected.get(), 1);
            }
        }
        app.facts.checks[6].set(app.facts.checks[6].get() + 1);
        app.facts.released.set(app.facts.released.get() + 1);
    }
}
