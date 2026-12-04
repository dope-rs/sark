use dope::manifold::app::Maintain;
use dope::manifold::client::app::SendEvents;
use dope::manifold::network::conn::egress::metadata::Queue;
use std::{convert::Infallible, mem::MaybeUninit, num::NonZero, ops::ControlFlow};

use dope::core::driver::route::Identity;
use dope::core::driver::schedule::app::Work;
use dope::core::driver::schedule::ready;
use dope::core::driver::schedule::{Waits, clock};
use dope::core::io::transfer;
use dope::core::{Errno, driver};
use dope::manifold::app::receive;
use dope::manifold::client::app::connect::Full;
use dope::manifold::client::app::failure::Observed;
use dope::manifold::client::app::{request, resume};
use dope::manifold::client::close::Request as _;
use dope::manifold::client::conn::open;
use dope::manifold::client::port::error::Open;
use dope::manifold::client::session::{
    self, codec,
    response::{self, work},
};
use dope::manifold::client::{app, attempt, close, conn};
use dope::manifold::network::{
    conn::egress::{self, pair},
    wire,
};
use o3::{
    base::{Either, cell::region},
    buffer::{self, hold, pool, resident, segments, storage::Shared, write::consume::scope},
    mem::{quota, slot},
};

use crate::client::manifold::{channel::Port, conn::Pending, error};

pub struct Driver<'port, 'd: 'port, ID: Identity> {
    port: &'port Port<'d, ID>,
    codec: codec::Bytes,
}

impl<'port, 'd: 'port, ID: Identity> Driver<'port, 'd, ID> {
    pub(super) fn new(port: &'port Port<'d, ID>) -> Self {
        Self {
            port,
            codec: codec::Bytes,
        }
    }
}

impl<'port, 'd: 'port, ID: Identity + 'd>
    SendEvents<'d, Either<pool::Cursor, pair::Source<segments::raw::Data<'d, (), Infallible>>>, ID>
    for &mut Driver<'port, 'd, ID>
{
    fn sent(
        self,
        conn: conn::Id<'d, ID>,
        _: egress::Pending,
        token: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        let state = self.port.shared.get_mut(token);
        self.port.shared.wake_space(state);
        if state.has_output(conn) {
            state.signal(conn);
        }
    }

    fn cancel(
        self,
        _: slot::Occupied<
            '_,
            Either<pool::Cursor, pair::Source<segments::raw::Data<'d, (), Infallible>>>,
        >,
        token: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        let state = self.port.shared.get_mut(token);
        self.port.shared.wake_space(state);
    }
}

impl<'port, 'd: 'port, ID: Identity + 'd, W: wire::Spec + 'd> app::Application<'port, 'd, W, ID>
    for Driver<'port, 'd, ID>
{
    type ConnState = ();
    type Continuation = resume::Retained;
    type Connect = Full;
    type Failure = Observed;
    type Send = Either<pool::Cursor, pair::Source<segments::raw::Data<'d, (), Infallible>>>;
    type Requests = request::Enabled;

    fn send_events(&mut self) -> Option<impl SendEvents<'d, Self::Send, ID>> {
        Some(self)
    }

    fn send_failed(
        &self,
        conn: conn::Id<'d, ID>,
        failure: conn::Transmit,
        regions: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) -> Option<conn::Transmit> {
        let state = self.port.shared.get_mut(&mut regions.1);
        state.fail(conn, error::Error::Transmit(failure));
        self.port.shared.wake_all();
        Some(failure)
    }

    fn io_fail(
        &mut self,
        failure: Errno,
        conn: conn::Id<'d, ID>,
        _: &mut Self::ConnState,
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    ) {
        let state = self.port.shared.get_mut(driver.state_token());
        state.fail(conn, error::Error::Transport(failure));
        self.port.shared.wake_all();
    }

    fn disconnect(
        &mut self,
        proof: conn::Retired<'d, ID, Self>,
        _: slot::Occupied<'_, impl AsMut<Self::ConnState>>,
        reason: &close::Reason,
        transmit: &mut Option<conn::Transmit>,
        driver: &mut driver::Local<'d>,
    ) {
        let conn = proof.connection();
        let state = self.port.shared.get_mut(driver.state_token());
        if let Some(failure) = transmit.take() {
            state.fail(conn, error::Error::Transmit(failure));
        }
        state.disconnect(conn, *reason);
        self.port.shared.wake_all();
    }

    fn progress(
        &self,
        _: &region::Token<region::Identity<'d>>,
        _: clock::Clock<'_, 'd>,
        _: Option<&mut Waits<'d>>,
    ) -> ControlFlow<()> {
        self.port.shared.progress()
    }

    fn maintenance(&mut self) -> Option<impl Maintain<'d>> {
        Some(&self.port.shared)
    }

    fn stopping(&mut self) -> Option<impl app::Stop> {
        Some(self.port)
    }
}

impl<'port, 'd: 'port, ID: Identity + 'd, W: wire::Spec + 'd> session::Parser<'port, 'd, W, ID>
    for Driver<'port, 'd, ID>
{
    fn clear_send(
        &mut self,
        conn: conn::Id<'d, ID>,
        _: &Self::ConnState,
        _: close::Reason,
        work: Work<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        let mut drain = match self.port.io.retire(conn, work, driver.region_token()) {
            ControlFlow::Break(result) => return result,
            ControlFlow::Continue(drain) => drain,
        };
        while let quota::Admission::Item(value) = drain.take() {
            drop(value);
        }
        drain.finish()
    }

    fn quarantine(
        &self,
        conn: conn::Id<'d, ID>,
        _: &mut Self::ConnState,
        reason: close::Reason,
        regions: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        let state = self.port.shared.get_mut(&mut regions.1);
        state.retire(conn, reason);
        self.port.shared.wake_all();
    }

    type Observation = ();
    type Codec = codec::Bytes;
    type Pending = Pending<'d>;

    fn codec(&self) -> &Self::Codec {
        &self.codec
    }

    fn decode<A: work::Admission>(
        &mut self,
        conn: &mut session::Connection<'port, 'd, ID, Self, W>,
        id: conn::Id<'d, ID>,
        budget: &resident::Budget<'d>,
        work: &mut A,
        close: &conn::Closing,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if !conn.next(work, false)? {
            return Ok(false);
        }
        let cause = 'decode: {
            let (storage, _, _, _) = conn.parts();
            let Some(count) = NonZero::new(storage.as_ref().len()) else {
                return conn.wait(None);
            };
            let selected = match buffer::raw::Input::from(&mut *storage)
                .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)
            {
                Ok(selected) => selected,
                Err(cause) => break 'decode cause,
            };
            let mut head = MaybeUninit::uninit();
            let retained = self.retain(
                selected.view(),
                count,
                budget,
                id,
                close,
                driver,
                slot::raw::Vacant::new(&mut head),
            );
            selected.commit();
            let pending = conn.direct();
            if let Some(head) = retained {
                Pending::settle(
                    pending.ready(Pending::Owner(head.into_inner())),
                    self.port,
                    id,
                    close,
                    driver,
                );
            } else {
                *pending = response::raw::Pending::default();
            }
            return Ok(true);
        };
        self.reject(cause, id, close, driver);
        *conn.direct() = response::raw::Pending::default();
        Ok(false)
    }

    fn decode_eof<A: work::Admission>(
        &mut self,
        conn: &mut session::Connection<'port, 'd, ID, Self, W>,
        id: conn::Id<'d, ID>,
        budget: &resident::Budget<'d>,
        work: &mut A,
        close: &impl close::Request,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if conn.admit(work).is_pending() {
            return Ok(false);
        }
        let cause = 'eof: {
            let (source, _, _, _) = conn.parts();
            let Some(count) = NonZero::new(source.as_ref().len()) else {
                *conn.clear(&self.codec) = response::raw::Pending::default();
                return Ok(true);
            };
            let view = match buffer::View::new(&*source).try_get(0..count.get()) {
                Ok(view) => view,
                Err(cause) => break 'eof cause,
            };
            let mut head = MaybeUninit::uninit();
            let retained = self.retain(
                view,
                count,
                budget,
                id,
                close,
                driver,
                slot::raw::Vacant::new(&mut head),
            );
            let pending = conn.clear(&self.codec);
            if let Some(head) = retained {
                Pending::settle(
                    pending.ready(Pending::Owner(head.into_inner())),
                    self.port,
                    id,
                    close,
                    driver,
                );
            } else {
                *pending = response::raw::Pending::default();
            }
            return Ok(true);
        };
        self.reject(scope::Error::Range(cause), id, close, driver);
        *conn.clear(&self.codec) = response::raw::Pending::default();
        Ok(true)
    }
}

impl<'port, 'd: 'port, ID: Identity> Driver<'port, 'd, ID> {
    fn reject(
        &self,
        cause: scope::Error,
        conn: conn::Id<'d, ID>,
        close: &impl close::Request,
        driver: &mut driver::Local<'d>,
    ) {
        let state = self.port.shared.get_mut(driver.state_token());
        state.fail(conn, error::Error::Input(cause));
        close.request(close::Directive::reconnect(close::Reason::Protocol));
        self.port.shared.wake();
        self.port.shared.wake_space(state);
        state.signal(conn);
    }

    fn retain<'a, S: hold::raw::Retain<'d>>(
        &self,
        view: buffer::View<'_, S>,
        count: NonZero<usize>,
        budget: &resident::Budget<'d>,
        conn: conn::Id<'d, ID>,
        close: &impl close::Request,
        driver: &mut driver::Local<'d>,
        mut place: slot::raw::Vacant<'a, Shared<resident::State<'d>>>,
    ) -> Option<slot::Occupied<'a, Shared<resident::State<'d>>>> {
        let state = self.port.shared.get_mut(driver.state_token());
        let session = state.get_mut(conn)?;
        let error = match session.connection.ingress().try_bind(*budget) {
            Ok(()) => {
                let retained = if sark_h2::INGRESS_RETENTION.can_share(count, &view) {
                    S::try_retain(view, budget, place.get_mut())
                } else {
                    S::try_copy(view, budget, place.get_mut())
                };
                match retained {
                    Ok(()) => {
                        // SAFETY: Retain wrote this exact vacant slot once on success.
                        // Its original local is exclusive, unpinned, and has no other destructor.
                        return Some(unsafe { place.assume_init() });
                    }
                    Err(cause) => error::Error::Retention(cause),
                }
            }
            Err(cause) => error::Error::Protocol(cause.into()),
        };
        state.fail(conn, error);
        self.port.shared.wake_all();
        close.request(close::Directive::reconnect(close::Reason::Local(
            close::LocalOrigin::ResourceFailure,
        )));
        None
    }
}

impl<'port, 'd: 'port, ID: Identity + 'd, W: wire::Spec + 'd> app::Requests<'port, 'd, W, ID>
    for Driver<'port, 'd, ID>
{
    fn drain(
        &self,
        _: &mut session::Connection<'port, 'd, ID, Self, W>,
        requests: &mut request::Requests<'_, '_, 'd, Self::Send, ID>,
        token: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        let shared = &self.port.shared;
        let state = token.borrow_mut(&shared.state);
        self.port.shared.drain(state);
        let _ = self.port.io.drain_ready(requests);
        state.drain(requests, &shared.completion_waiters);
    }
}

impl<'port, 'd: 'port, ID: Identity + 'd, W: wire::Spec + 'd> app::Connected<'port, 'd, W, ID>
    for Driver<'port, 'd, ID>
{
    fn register(&self, active: &conn::Activation<'_, 'd, ID>) -> app::Admission {
        match self.port.io.try_activate(active) {
            Ok(()) => app::Admission::Attached,
            Err(Open::Exhausted) => app::Admission::Rejected(close::Directive::cut_final(
                close::Reason::Capacity(close::Capacity::Transport),
            )),
            Err(Open::Unknown | Open::Occupied) => {
                app::Admission::Rejected(close::Directive::cut_final(close::Reason::Protocol))
            }
        }
    }

    fn connect(
        &mut self,
        active: conn::Activation<'_, 'd, ID>,
        _: &mut Self::ConnState,
        close: &conn::Closing,
        _: Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    ) {
        let (_, _, lifetime, ready) = active.into_parts();
        let conn = lifetime.connection();
        let seed = driver.driver_ref().random_seed();
        let state = self.port.shared.get_mut(driver.state_token());
        if let Err(reason) = state.connect(lifetime, ready, seed) {
            close.request(close::Directive::reconnect(reason));
            return;
        }
        self.port.shared.cancels.ready(ready);
        self.port.shared.wake();
        self.port.shared.wake_senders();
        state.signal(conn);
    }
}

impl<'port, 'd: 'port, ID: Identity + 'd, W: wire::Spec + 'd> app::Failed<'port, 'd, W, ID>
    for Driver<'port, 'd, ID>
{
    fn failed(
        &mut self,
        _: attempt::Completion<'_, 'd, ID>,
        _: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.port.shared.wake();
        self.port.shared.wake_senders();
    }
}

impl<'port, 'd: 'port, ID: Identity + 'd, W: wire::Spec + 'd> app::Exhausted<'port, 'd, W, ID>
    for Driver<'port, 'd, ID>
{
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, ID>,
        cause: open::Exhaustion,
        driver: &mut driver::Local<'d>,
    ) {
        self.port
            .shared
            .get_mut(driver.state_token())
            .exhaust(cause);
        self.port.shared.wake();
        self.port.shared.wake_senders();
    }
}

impl<'port, 'd: 'port, ID: Identity + 'd> response::Resume<'d, Driver<'port, 'd, ID>, (), ID>
    for Pending<'d>
{
    fn resume<A: work::Admission>(
        pending: response::raw::Ready<'_, Self>,
        app: &mut Driver<'port, 'd, ID>,
        _: &mut (),
        id: conn::Id<'d, ID>,
        work: &mut A,
        close: &impl close::Request,
        driver: &mut driver::Local<'d>,
    ) {
        if work.admit().is_ready() {
            Pending::settle(pending, app.port, id, close, driver);
        }
    }
}
