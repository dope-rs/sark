use std::{convert::Infallible, mem, pin::Pin};

use dope::core::driver;
use dope::core::driver::route::Identity;
use dope::core::driver::schedule::clock;
use dope::core::random::Seed;
use dope::manifold::app::receive;
use dope::manifold::app::receive::limits::Budget;
use dope::manifold::network::connection::slot::types::CloseGate;
use dope::manifold::network::listener::{conn, handler};
use dope::manifold::network::wire;
use dope::manifold::network::wire::receive::scoped;
use dope::net::link::egress::data;
use handler::Application;
use sark_http::preface::{self, Prefix};

use super::{
    Build,
    app::{App, State},
};
use crate::server::app;

type Link<'a, 'w, 'd, ID, A> = conn::Ctx<
    'a,
    'w,
    'd,
    ID,
    <A as Application<'w, 'd, ID>>::Wire,
    <A as Application<'w, 'd, ID>>::Egress,
    <A as Application<'w, 'd, ID>>::EgressTag,
    <A as Application<'w, 'd, ID>>::EgressMode,
>;
type Read<'s> = Result<receive::Outcome, scoped::Pending<'s>>;

pub trait Http1<'w, 'd: 'w, ID: Identity>: Application<'w, 'd, ID> {
    type TransportTag;
    fn prefixed(prefix: Prefix) -> Self::Conn;
    fn receive_head<'s>(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: Link<'_, 'w, 'd, ID, Self>,
        head: scoped::Head<'s, 'w, 'd, Self::Wire>,
        driver: &mut driver::Local<'d>,
    ) -> Read<'s>;
}

#[pin_project::pin_project]
pub struct Cleartext<H, T> {
    #[pin]
    http: H,
    #[pin]
    h2: T,
}

impl<'d, ID: Identity, A: app::Spec<'d, G>, F, B, G> App<'d, ID, A, wire::Identity, F, B, (), G> {
    pub fn cleartext<'w, H: Http1<'w, 'd, ID>>(
        self,
        http: H,
        retention: Budget,
    ) -> Cleartext<H, App<'d, ID, A, wire::Identity, F, H::Egress, (), G>>
    where
        'd: 'w,
    {
        let retention = self.retention.max(retention);
        Cleartext {
            http,
            h2: App {
                router: self.router,
                tasks: self.tasks,
                limits: self.limits,
                machine: self.machine,
                execution: self.execution,
                mode: self.mode,
                deadlines: self.deadlines,
                app: self.app,
                fault: self.fault,
                retention,
                wire: core::marker::PhantomData,
            },
        }
    }
}

pub enum Connection<H, T> {
    Preface(Prefix),
    Http1(H),
    Http2(T),
}

impl<'w, 'd: 'w, ID: Identity, H, A, F, B, I: receive::Mode<wire::Identity>, G>
    Application<'w, 'd, ID> for Cleartext<H, App<'d, ID, A, wire::Identity, F, B, (), G>>
where
    H: Http1<'w, 'd, ID, Wire = wire::Identity, Input = I, TransportTag = (), EgressTag = ()>,
    A: app::Spec<'d, G>,
    B: data::raw::Payload<'d>,
    App<'d, ID, A, wire::Identity, F, B, (), G>: Application<
            'w,
            'd,
            ID,
            Wire = wire::Identity,
            Input = receive::Scoped<true>,
            Conn = State<'d, ID, A, (), G>,
            Build = Build<A::Build>,
            Egress = H::Egress,
            EgressTag = (),
            EgressMode = H::EgressMode,
        >,
{
    type Conn = Connection<H::Conn, State<'d, ID, A, (), G>>;
    type Build = Infallible;
    type Wire = wire::Identity;
    type WireFailure = handler::failures::Close;
    type Egress = H::Egress;
    type EgressTag = ();
    type EgressMode = H::EgressMode;
    type Input = receive::Scoped<true>;
    const NOTIFY: bool = true;
    const DRAIN_NOTIFY: bool = H::DRAIN_NOTIFY;

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Infallible> {
        Ok(Connection::Preface(Prefix::default()))
    }
    fn build_failed(self: Pin<&mut Self>, error: Infallible) {
        match error {}
    }
    fn timing(&self) -> handler::Timing {
        handler::Timing::managed()
    }
    fn deadline(self: Pin<&Self>, _: clock::Clock<'_, 'd>) -> Option<clock::Deadline<'d>> {
        None
    }
    fn is_gated(state: &Self::Conn) -> bool {
        match state {
            Connection::Http1(_) => I::APPLICATION_GATED,
            Connection::Http2(state) => {
                <App<'d, ID, A, wire::Identity, F, B, (), G> as Application<'w, 'd, ID>>::is_gated(
                    state,
                )
            }
            Connection::Preface(_) => false,
        }
    }
    fn is_blocked(
        self: Pin<&Self>,
        state: &Self::Conn,
        conn: conn::Ref<'_, 'w, 'd, ID, wire::Identity>,
    ) -> bool {
        match state {
            Connection::Http1(state) => self.project_ref().http.is_blocked(state, conn),
            Connection::Http2(state) => self.project_ref().h2.is_blocked(state, conn),
            Connection::Preface(_) => false,
        }
    }
    fn can_receive(
        self: Pin<&Self>,
        state: &Self::Conn,
        conn: conn::Ref<'_, 'w, 'd, ID, wire::Identity>,
    ) -> bool {
        match state {
            Connection::Http1(state) => self.project_ref().http.can_receive(state, conn),
            Connection::Http2(_) | Connection::Preface(_) => false,
        }
    }
    fn close_gate(
        self: Pin<&Self>,
        state: &Self::Conn,
        conn: conn::Ref<'_, 'w, 'd, ID, wire::Identity>,
    ) -> CloseGate {
        match state {
            Connection::Http1(state) => self.project_ref().http.close_gate(state, conn),
            Connection::Http2(state) => self.project_ref().h2.close_gate(state, conn),
            Connection::Preface(_) => CloseGate::Immediate,
        }
    }
    fn timeout(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: Link<'_, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
    ) -> handler::Timeout<'d> {
        match state {
            Connection::Http1(state) => self.project().http.timeout(state, conn, driver),
            Connection::Http2(state) => self.project().h2.timeout(state, conn, driver),
            Connection::Preface(_) => handler::Timeout::Discard,
        }
    }
    fn drain(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: Link<'_, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
    ) -> handler::Drain {
        match state {
            Connection::Http1(state) => self.project().http.drain(state, conn, driver),
            Connection::Http2(state) => self.project().h2.drain(state, conn, driver),
            Connection::Preface(_) => handler::Drain::Discard,
        }
    }
    fn activate(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: Link<'_, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
    ) {
        match state {
            Connection::Http1(state) => self.project().http.activate(state, conn, driver),
            Connection::Http2(state) => self.project().h2.activate(state, conn, driver),
            Connection::Preface(_) => {}
        }
    }
    fn eof(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: Link<'_, 'w, 'd, ID, Self>,
        end: receive::End,
        driver: &mut driver::Local<'d>,
    ) {
        if let Connection::Http1(state) = state {
            self.project().http.eof(state, conn, end, driver);
        }
    }
    fn discarded(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: Link<'_, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
    ) {
        if let Connection::Http1(state) = state {
            self.project().http.discarded(state, conn, driver);
        }
    }
    fn close(self: Pin<&mut Self>, state: &mut Self::Conn, id: conn::Id<'d, ID>) {
        match state {
            Connection::Http1(state) => self.project().http.close(state, id),
            Connection::Http2(state) => self.project().h2.close(state, id),
            Connection::Preface(_) => {}
        }
    }

    fn send(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: Link<'_, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
    ) {
        match state {
            Connection::Http1(state) => self.project().http.send(state, conn, driver),
            Connection::Http2(state) => self.project().h2.send(state, conn, driver),
            Connection::Preface(_) => {}
        }
    }

    fn drains(state: &Self::Conn) -> bool {
        matches!(state, Connection::Http1(http) if H::drains(http))
    }
    fn send_drained(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: conn::Drained<'_, 'w, 'd, ID, wire::Identity>,
    ) -> handler::PostDrain {
        match state {
            Connection::Http1(state) => self.project().http.send_drained(state, conn),
            Connection::Http2(_) | Connection::Preface(_) => handler::PostDrain::Idle,
        }
    }

    fn retention(&self) -> Budget {
        self.h2.retention
    }

    fn receive<'s, R: o3::buffer::bytes::TryRetain>(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: Link<'_, 'w, 'd, ID, Self>,
        input: scoped::Input<'s, 'w, 'd, wire::Identity>,
        driver: &mut driver::Local<'d>,
    ) -> Read<'s>
    where
        'w: 's,
    {
        let this = self.project();
        match state {
            Connection::Http2(state) => this.h2.receive::<R>(state, conn, input, driver),
            Connection::Http1(state) => {
                let Some(head) = input.head() else {
                    return Ok(receive::Outcome::Continue);
                };
                this.http.receive_head(state, conn, head, driver)
            }
            Connection::Preface(prefix) => {
                let Some(head) = input.head() else {
                    return Ok(receive::Outcome::Continue);
                };
                let partial = !prefix.as_ref().is_empty();
                match mem::take(prefix).read(head.input().as_ref()) {
                    Ok((_, preface::Read::Pending(matched))) => {
                        *prefix = matched;
                        if !partial
                            && let Err(cause) =
                                conn.try_ensure_deadline(driver.driver_ref().clock().now())
                        {
                            conn.reject_deadline(cause);
                            return Ok(receive::Outcome::CloseAfter);
                        }
                        match head.finish() {
                            Ok(rest) => {
                                rest.settle()?;
                                Ok(receive::Outcome::Continue)
                            }
                            Err(cause) => {
                                Ok(receive::Outcome::Failed(receive::Failure::Input(cause)))
                            }
                        }
                    }
                    Ok((count, preface::Read::Complete(complete))) => {
                        select_h2::<R, _, _, _, _, _, _>(
                            this.h2, state, conn, complete, partial, head, count, driver,
                        )
                    }
                    Err(mismatch) => {
                        let mut selected = H::prefixed(mismatch.into_parts().0);
                        let result = this.http.receive_head(&mut selected, conn, head, driver);
                        *state = Connection::Http1(selected);
                        result
                    }
                }
            }
        }
    }
}

#[inline(never)]
fn select_h2<'s, 'w, 'd: 'w, R: o3::buffer::bytes::TryRetain, ID: Identity, H, A, F, B, G>(
    app: Pin<&mut App<'d, ID, A, wire::Identity, F, B, (), G>>,
    state: &mut Connection<H, State<'d, ID, A, (), G>>,
    mut conn: Link<'_, 'w, 'd, ID, App<'d, ID, A, wire::Identity, F, B, (), G>>,
    complete: preface::Complete,
    partial: bool,
    head: scoped::Head<'s, 'w, 'd, wire::Identity>,
    count: usize,
    driver: &mut driver::Local<'d>,
) -> Read<'s>
where
    A: app::Spec<'d, G>,
    B: data::raw::Payload<'d>,
    App<'d, ID, A, wire::Identity, F, B, (), G>: Application<
            'w,
            'd,
            ID,
            Wire = wire::Identity,
            Input = receive::Scoped<true>,
            Conn = State<'d, ID, A, (), G>,
            Build = Build<A::Build>,
        >,
{
    let mut selected =
        match app.connection_after_preface(driver.driver_ref().random_seed(), complete) {
            Ok(selected) => selected,
            Err(cause) => {
                app.build_failed(cause);
                return Ok(receive::Outcome::CloseAfter);
            }
        };
    if partial {
        conn.cancel_deadline();
    }
    let result = match head.consume_max(count) {
        Ok(rest) => app.receive::<R>(&mut selected, conn, rest, driver),
        Err(cause) => Ok(receive::Outcome::Failed(receive::Failure::Input(cause))),
    };
    *state = Connection::Http2(selected);
    result
}
