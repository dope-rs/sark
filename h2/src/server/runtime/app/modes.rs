use dope::manifold::network::listener::native;
use o3::buffer::resident;
use std::{convert::Infallible, fmt, mem::take, pin};

use crate::{
    conn::{Error, ingress::PrefacePhase, machine::ops},
    server::{
        app::{self, link},
        runtime::{
            self,
            app::{App, Http1, Link, State, flow},
            input,
        },
    },
    stream::Key,
};
use dope::{
    core::{
        driver,
        driver::{Seed, route::Identity, schedule::clock},
    },
    manifold::{
        app::receive::{self, limits::Budget},
        network::{
            conn::{
                Stated,
                egress::{self, exec},
                slot::types::CloseGate,
            },
            listener::{
                conn,
                handler::{self, Application, events, failures},
            },
            wire::{self, receive::scoped},
        },
    },
};
use o3::{
    buffer::{bytes, segments},
    mem,
};
use sark_core::{
    deadline::control,
    life::{mode, session::report::Report},
    manifold::schedule,
};
use sark_http::{
    payload::compress::dynamic::hash,
    preface::{self, Prefix},
};

#[pin_project::pin_project]
pub struct Cleartext<H, T> {
    #[pin]
    pub(super) http: H,
    #[pin]
    pub(super) h2: T,
}

pub enum Protocol<H, T> {
    Preface(Prefix),
    Http1(H),
    Http2(T),
}

pub enum Sent<W> {
    Serial(W),
    Multiplexed,
}

impl<'w, 'd: 'w, ID, H, A, P, I> Application<'w, 'd, ID>
    for Cleartext<H, App<'d, ID, A, wire::Identity, P, mode::Disabled, control::Disabled>>
where
    ID: Identity + 'd,
    I: receive::Mode<wire::Identity>,
    H: Http1<
            'w,
            'd,
            ID,
            Wire = wire::Identity,
            Native = native::Fixed,
            Input = I,
            TransportTag = [u8; 0],
            EgressTag = [u8; 0],
            EgressMode = exec::Guaranteed<A::Egress>,
        >,
    A: app::Spec<'d, ID, Due: From<Infallible>>,
    A::Build: fmt::Debug,
    P: Report<
            conn::Id<'d, ID>,
            Key,
            Error,
            Sink: link::Wire<'d, wire::Identity, ID, runtime::Build<A::Build>>,
        >,
    segments::raw::Data<'d, (), Infallible>: mem::raw::Convert<H::Egress>,
{
    type Conn = Protocol<H::Conn, State<'d, ID, A, control::Disabled>>;
    type Build = Infallible;
    type Wire = wire::Identity;
    type Native = native::Fixed;
    type WireFailure = failures::Close;
    type Activity = events::Enabled<Self>;
    type Closing = events::Enabled;
    type Egress = H::Egress;
    type EgressTag = [u8; 0];
    type EgressMode = H::EgressMode;
    type Input = receive::Delivery<receive::Scoped, true, true>;
    type Peer = ();
    const NOTIFY: bool = true;
    const TIMING: handler::Timing = handler::Timing::Managed;

    fn connection(
        self: pin::Pin<&Self>,
        _: &Seed,
        (): (),
        _: &resident::Budget<'d, ID::Path>,
    ) -> Result<Self::Conn, Infallible> {
        Ok(Protocol::Preface(Prefix::default()))
    }
    fn deadline(self: pin::Pin<&Self>, _: clock::Clock<'_, 'd>) -> Option<clock::Deadline<'d>> {
        None
    }
    fn is_blocked(
        self: pin::Pin<&Self>,
        state: &Self::Conn,
        conn: conn::Ref<'_, 'w, 'd, ID, wire::Identity>,
        pending: egress::Pending,
    ) -> bool {
        match state {
            Protocol::Http1(state) => {
                I::APPLICATION_GATED && self.project_ref().http.is_blocked(state, conn, pending)
            }
            Protocol::Http2(state) => self.project_ref().h2.is_blocked(state, conn, pending),
            Protocol::Preface(_) => false,
        }
    }
    fn close_gate(
        self: pin::Pin<&Self>,
        state: &Self::Conn,
        conn: conn::Ref<'_, 'w, 'd, ID, wire::Identity>,
    ) -> CloseGate {
        match state {
            Protocol::Http1(state) => self.project_ref().http.close_gate(state, conn),
            Protocol::Http2(state) => self.project_ref().h2.close_gate(state, conn),
            Protocol::Preface(_) => CloseGate::Immediate,
        }
    }
    fn timeout(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: Link<'_, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
    ) -> handler::Timeout<'d> {
        match state {
            Protocol::Http1(state) => self.project().http.timeout(state, conn, driver),
            Protocol::Http2(state) => flow::turn::<true, _, _, _, _, _, _, _>(
                self.project().h2,
                state,
                &mut conn,
                driver,
                None,
                schedule::Egress::Unchanged,
            ),
            Protocol::Preface(_) => handler::Timeout::Discard,
        }
    }
    fn drain(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: Link<'_, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
    ) -> handler::Drain {
        match state {
            Protocol::Http1(state) => self.project().http.drain(state, conn, driver),
            Protocol::Http2(state) => {
                let activity =
                    State::<'d, ID, A, control::Disabled>::activity(&state.app, &state.carrier);
                let drain = ops::Drain::begin(state.carrier.egress(), activity);
                let complete = matches!(drain, ops::Drain::Complete)
                    || state.carrier.state().lifecycle().is_closing();
                let this = self.project();
                let h2 = this.h2.project();
                if state.carrier.protocol().queued() != 0 || complete {
                    flow::flush::<ID, A, _, _, _, control::Disabled, _>(
                        &state.app,
                        &mut state.carrier,
                        &mut conn,
                        driver,
                        None,
                        h2.mode,
                        h2.fault,
                    );
                }
                if complete {
                    handler::Drain::Complete
                } else {
                    handler::Drain::Pending
                }
            }
            Protocol::Preface(_) => handler::Drain::Discard,
        }
    }

    fn retention(&self) -> Budget {
        self.h2.plan.receive
    }

    fn receive<'s, R: bytes::TryRetain>(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: Link<'_, 'w, 'd, ID, Self>,
        input: Option<scoped::Head<'s, 'w, 'd, wire::Identity, ID::Path>>,
        driver: &mut driver::Local<'d>,
    ) -> Result<receive::Outcome, scoped::Pending<'s>>
    where
        'w: 's,
    {
        let this = self.project();
        match state {
            Protocol::Http2(state) => {
                let mut source = input::raw::Source::new(input);
                flow::turn::<false, _, _, _, _, _, _, _>(
                    this.h2,
                    state,
                    &mut conn,
                    driver,
                    Some(&mut source),
                    schedule::Egress::Unchanged,
                );
                source.settle()
            }
            Protocol::Http1(state) => {
                let Some(head) = input else {
                    return Ok(receive::Outcome::Continue);
                };
                this.http.receive_head(state, conn, head, driver)
            }
            Protocol::Preface(prefix) => {
                let Some(head) = input else {
                    return Ok(receive::Outcome::Continue);
                };
                let partial = !prefix.as_ref().is_empty();
                match take(prefix).read([head.input().as_ref()]) {
                    Ok((_, preface::Read::Pending(matched))) => {
                        *prefix = matched;
                        if !partial
                            && let Err(cause) = conn.try_ensure(driver.driver_ref().clock().now())
                        {
                            conn.reject(conn::Failure::Deadline(cause));
                            return Ok(receive::Outcome::CloseAfter);
                        }
                        match head.finish() {
                            Ok(rest) => {
                                scoped::Head::settle(rest)?;
                                Ok(receive::Outcome::Continue)
                            }
                            Err(cause) => {
                                Ok(receive::Outcome::Failed(receive::Failure::Input(cause)))
                            }
                        }
                    }
                    Ok((count, preface::Read::Complete(_))) => {
                        let mut selected = match State::try_new(
                            &this.h2.app,
                            &this.h2.plan,
                            &this.h2.deadlines,
                            hash::Seed::new(driver.driver_ref().random_seed()),
                            PrefacePhase::InitialSettings,
                            *head.budget(),
                        ) {
                            Ok(selected) => selected,
                            Err(cause) => {
                                failures::Build::rejected(cause, this.h2);
                                conn.close_after(Stated::Capacity);
                                return Ok(receive::Outcome::CloseAfter);
                            }
                        };
                        if partial {
                            conn.cancel();
                        }
                        let result = match head.consume_max(count) {
                            Ok(rest) => {
                                let mut source = input::raw::Source::new(rest);
                                flow::turn::<false, _, _, _, _, _, _, _>(
                                    this.h2,
                                    &mut selected,
                                    &mut conn,
                                    driver,
                                    Some(&mut source),
                                    schedule::Egress::Unchanged,
                                );
                                source.settle()
                            }
                            Err(cause) => {
                                Ok(receive::Outcome::Failed(receive::Failure::Input(cause)))
                            }
                        };
                        *state = Protocol::Http2(selected);
                        result
                    }
                    Err(mismatch) => {
                        let mut selected = H::prefixed(mismatch.into_parts().0);
                        let result = this.http.receive_head(&mut selected, conn, head, driver);
                        *state = Protocol::Http1(selected);
                        result
                    }
                }
            }
        }
    }
}

impl<'w, 'd: 'w, ID, H, A, P, I> events::Activity<'w, 'd, ID, Self>
    for Cleartext<H, App<'d, ID, A, wire::Identity, P, mode::Disabled, control::Disabled>>
where
    ID: Identity + 'd,
    I: receive::Mode<wire::Identity>,
    H: Http1<
            'w,
            'd,
            ID,
            Wire = wire::Identity,
            Native = native::Fixed,
            Input = I,
            TransportTag = [u8; 0],
            EgressTag = [u8; 0],
            EgressMode = exec::Guaranteed<A::Egress>,
        >,
    A: app::Spec<'d, ID, Due: From<Infallible>>,
    A::Build: fmt::Debug,
    P: Report<
            conn::Id<'d, ID>,
            Key,
            Error,
            Sink: link::Wire<'d, wire::Identity, ID, runtime::Build<A::Build>>,
        >,
    segments::raw::Data<'d, (), Infallible>: mem::raw::Convert<H::Egress>,
{
    fn wake(
        self: pin::Pin<&mut Self>,
        state: &mut Protocol<H::Conn, State<'d, ID, A, control::Disabled>>,
        mut conn: Link<'_, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
        reason: events::Wake,
    ) {
        match state {
            Protocol::Http1(state) => {
                reason.dispatch::<ID, H>(self.project().http, state, conn, driver)
            }
            Protocol::Http2(state) => {
                if let events::Wake::Activate = reason {
                    flow::turn::<false, _, _, _, _, _, _, _>(
                        self.project().h2,
                        state,
                        &mut conn,
                        driver,
                        None,
                        schedule::Egress::Unchanged,
                    );
                }
            }
            Protocol::Preface(_) => {}
        }
    }
}

impl<'w, 'd: 'w, ID, H, A, P, I> events::Sent<'w, 'd, ID, Self>
    for Cleartext<H, App<'d, ID, A, wire::Identity, P, mode::Disabled, control::Disabled>>
where
    ID: Identity + 'd,
    I: receive::Mode<wire::Identity>,
    H: Http1<
            'w,
            'd,
            ID,
            Wire = wire::Identity,
            Native = native::Fixed,
            Input = I,
            TransportTag = [u8; 0],
            EgressTag = [u8; 0],
            EgressMode = exec::Guaranteed<A::Egress>,
        >,
    A: app::Spec<'d, ID, Due: From<Infallible>>,
    A::Build: fmt::Debug,
    P: Report<
            conn::Id<'d, ID>,
            Key,
            Error,
            Sink: link::Wire<'d, wire::Identity, ID, runtime::Build<A::Build>>,
        >,
    segments::raw::Data<'d, (), Infallible>: mem::raw::Convert<H::Egress>,
{
    type Work =
        Sent<<<H::Activity as events::Select<H>>::Send as events::Sent<'w, 'd, ID, H>>::Work>;

    fn select(
        state: &Protocol<H::Conn, State<'d, ID, A, control::Disabled>>,
    ) -> Option<Self::Work> {
        match state {
            Protocol::Http1(state) => {
                <<H::Activity as events::Select<H>>::Send>::select(state).map(Sent::Serial)
            }
            Protocol::Http2(_) => Some(Sent::Multiplexed),
            Protocol::Preface(_) => None,
        }
    }

    fn resume(
        work: Self::Work,
        app: pin::Pin<&mut Self>,
        state: &mut Protocol<H::Conn, State<'d, ID, A, control::Disabled>>,
        mut conn: Link<'_, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
    ) {
        match (work, state) {
            (Sent::Serial(work), Protocol::Http1(state)) => {
                <<H::Activity as events::Select<H>>::Send>::resume(
                    work,
                    app.project().http,
                    state,
                    conn,
                    driver,
                )
            }
            (Sent::Multiplexed, Protocol::Http2(state)) => {
                flow::turn::<false, _, _, _, _, _, _, _>(
                    app.project().h2,
                    state,
                    &mut conn,
                    driver,
                    None,
                    schedule::Egress::Released,
                );
            }
            _ => {}
        }
    }
}

impl<'w, 'd: 'w, ID, H, A, P, I> events::Closing<'w, 'd, ID, Self>
    for Cleartext<H, App<'d, ID, A, wire::Identity, P, mode::Disabled, control::Disabled>>
where
    ID: Identity + 'd,
    I: receive::Mode<wire::Identity>,
    H: Http1<
            'w,
            'd,
            ID,
            Wire = wire::Identity,
            Native = native::Fixed,
            Input = I,
            TransportTag = [u8; 0],
            EgressTag = [u8; 0],
            EgressMode = exec::Guaranteed<A::Egress>,
        >,
    A: app::Spec<'d, ID, Due: From<Infallible>>,
    A::Build: fmt::Debug,
    P: Report<
            conn::Id<'d, ID>,
            Key,
            Error,
            Sink: link::Wire<'d, wire::Identity, ID, runtime::Build<A::Build>>,
        >,
    segments::raw::Data<'d, (), Infallible>: mem::raw::Convert<H::Egress>,
{
    fn closing(
        self: pin::Pin<&mut Self>,
        state: &mut Protocol<H::Conn, State<'d, ID, A, control::Disabled>>,
        end: events::End<'_, 'd, ID>,
    ) {
        if let events::End::Closing { id, cause } = end {
            match state {
                Protocol::Http1(state) => {
                    events::End::Closing { id, cause }.dispatch::<H>(self.project().http, state)
                }
                Protocol::Http2(state) => {
                    events::End::Closing { id, cause }.dispatch::<_>(self.project().h2, state)
                }
                Protocol::Preface(_) => {}
            }
        }
    }
}
