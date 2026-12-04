use dope::manifold::app::Maintain;
use dope::manifold::client::app::SendEvents;
use dope::manifold::network::conn::egress::metadata::Queue;
use std::{marker, mem, num};

use dope::core::client::{Context, Provider};
use dope::core::dope_sys::thread::Thread as _;
use dope::core::driver::route::{Identity, KeyTag};
use dope::core::driver::schedule::ready;
use dope::core::{Backend, Errno, driver};
use dope::manifold::client::app::connect::Full;
use dope::manifold::client::app::failure::Observed;
use dope::manifold::client::app::{request, resume};
use dope::manifold::client::session::codec::staging::Buffered;
use dope::manifold::client::session::codec::storage;
use dope::manifold::client::session::{self, codec};
use dope::manifold::client::{app, attempt, close, conn, conn::open, port};
use dope::manifold::network::{conn::egress, wire};
use o3::{
    base::cell::region,
    buffer::{
        self,
        resident::{self, staging},
        storage::Shared,
    },
    mem::slot,
};
use port::error;

use crate::{
    client::{
        self, CloseReason, Config,
        channel::Port,
        headers,
        mode::{Local, event::Event},
    },
    frame::Plan,
};

pub mod inputs;
mod opening;
mod parser;
mod status;

use inputs::{State, Storage};
pub use status::Status;

pub struct Codec {
    pub(super) config: Config,
    pub(super) staging: staging::Plan,
}

impl Codec {
    pub(super) fn try_new(config: Config) -> Result<Self, staging::Error> {
        let limit = config.max_frame_payload;
        let Ok(payload) = num::NonZero::<u32>::try_from(limit) else {
            return Err(staging::Error::LimitTooLarge { limit });
        };
        let limit = Plan::capacity(payload).get().max(headers::MAX_BYTES);
        let staging = staging::Plan::new(headers::MAX_BYTES, limit)?;
        Ok(Self { config, staging })
    }
}

impl codec::Codec for Codec {
    type Staging = Buffered;

    fn staging(&self) -> Result<staging::Plan, staging::Error> {
        Ok(self.staging)
    }

    type State<'d> = State;
    type Storage<S> = Storage<S>;

    fn input<'d, S>(&self, source: S, _: resident::Budget<'d>) -> (Storage<S>, State) {
        let state = State::default();
        (Storage::new(source), state)
    }

    fn source<S: buffer::raw::Source>(storage: &Storage<S>) -> &S {
        &storage.source
    }

    fn edit<S>(storage: &mut Storage<S>) -> storage::Edit<'_, S> {
        storage::Edit::new(&mut storage.source)
    }

    fn restart<'a, 'd, S>(
        &self,
        storage: &'a mut Storage<S>,
        state: &State,
    ) -> storage::Edit<'a, S> {
        storage.restart(state);
        Self::edit(storage)
    }
}

#[doc(hidden)]
pub struct Logic<'s, 'd, H, M = Local, ID: Identity = KeyTag<0>> {
    root: &'s Port<'d, ID>,
    handler: H,
    mode: marker::PhantomData<M>,
}

impl<'s, 'd, H, M, ID: Identity + 's> Provider<'d> for Logic<'s, 'd, H, M, ID> {
    type Client<'app>
        = client::Handle<'app, 'app, 'd, Self, ID>
    where
        Self: 'app,
        'd: 'app;

    fn provide<'app>(context: Context<'_, 'app, 'd, Self>) -> Self::Client<'app>
    where
        Self: 'app,
        'd: 'app,
    {
        let (source, bound) = context.into_parts();
        client::Handle {
            port: source.get_ref().root,
            _bound: bound,
        }
    }
}

impl<'s, 'd, H, M, ID: Identity> Logic<'s, 'd, H, M, ID> {
    pub const fn new(root: &'s Port<'d, ID>, handler: H) -> Self
    where
        'd: 's,
    {
        Self {
            root,
            handler,
            mode: marker::PhantomData,
        }
    }

    fn handshake(
        &mut self,
        state: &mut Status,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Result<headers::Encoded, client::Error>
    where
        M: Event<'d, H, ID>,
    {
        let mut bytes = mem::MaybeUninit::uninit();
        let nonce = Backend::entropy::<16>(&mut bytes).map_err(client::Error::Entropy)?;
        let key = crate::upgrade::Key::from_nonce(*nonce);
        state.begin(key.accept());
        let req = headers::Request::new(&self.root.codec.config, key.as_bytes());
        M::handshake(&mut self.handler, req, region)
    }
}

impl<'s, 'd, ID: Identity + 'd, H, M> SendEvents<'d, Shared, ID> for &mut Logic<'s, 'd, H, M, ID>
where
    M: Event<'d, H, ID>,
{
    fn sent(
        self,
        _: conn::Id<'d, ID>,
        _: egress::Pending,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        self.root.shared.wake_waiter();
    }

    fn cancel(
        self,
        payload: slot::Occupied<'_, Shared>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        drop(payload);
        self.root.shared.wake_waiter();
    }
}

impl<'s, 'w, 'd: 'w, ID: Identity + 'd, H, M, W> app::Application<'w, 'd, W, ID>
    for Logic<'s, 'd, H, M, ID>
where
    M: Event<'d, H, ID>,
    W: wire::Spec + 'd,
{
    type ConnState = Status;
    type Continuation = resume::Retained;
    type Connect = Full;
    type Failure = Observed;
    type Send = Shared;
    type Requests = request::Enabled;

    fn output(&mut self) -> Option<impl app::Prepare<'d, Self::ConnState, Self::Send, ID>> {
        Some(&self.root.shared)
    }

    fn send_events(&mut self) -> Option<impl SendEvents<'d, Self::Send, ID>> {
        Some(self)
    }

    fn io_fail(
        &mut self,
        error: Errno,
        _: conn::Id<'d, ID>,
        state: &mut Self::ConnState,
        close: &impl close::Request,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) {
        state.close(close, CloseReason::Io(error));
    }

    fn disconnect(
        &mut self,
        proof: conn::Retired<'d, ID, Self>,
        mut state: slot::Occupied<'_, impl AsMut<Self::ConnState>>,
        reason: &close::Reason,
        transmit: &mut Option<conn::Transmit>,
        driver: &mut driver::Local<'d>,
    ) {
        let state = state.get_mut().as_mut();
        let transmit = transmit.take();
        let id = proof.connection();
        self.root.shared.conn_id.clear(id);
        self.root.shared.wake_waiter();
        self.root.shared.wake();
        let closed = client::Closed {
            reason: state.take_reason(*reason),
            transmit,
        };
        M::close(&mut self.handler, closed, driver.region_token());
    }

    fn maintenance(&mut self) -> Option<impl Maintain<'d>> {
        Some(&self.root.shared)
    }

    fn stopping(&mut self) -> Option<impl app::Stop> {
        Some(&self.root.shared)
    }
}

impl<'s, 'w, 'd: 'w, ID: Identity + 'd, H, M, W> app::Connected<'w, 'd, W, ID>
    for Logic<'s, 'd, H, M, ID>
where
    M: Event<'d, H, ID>,
    W: wire::Spec + 'd,
{
    fn register(&self, entry: &conn::Activation<'_, 'd, ID>) -> app::Admission {
        match self.root.io.try_activate(entry) {
            Ok(()) => app::Admission::Attached,
            Err(error::Open::Unknown | error::Open::Exhausted) => app::Admission::Rejected(
                close::Directive::cut_final(close::Reason::Capacity(close::Capacity::Transport)),
            ),
            Err(error::Open::Occupied) => app::Admission::Rejected(close::Directive::cut_final(
                close::Reason::Local(close::LocalOrigin::ResourceFailure),
            )),
        }
    }

    fn connect(
        &mut self,
        _: conn::Activation<'_, 'd, ID>,
        state: &mut Self::ConnState,
        close: &conn::Closing,
        sink: Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    ) {
        let req = match self.handshake(state, driver.region_token()) {
            Ok(req) => req,
            Err(error) => {
                state.close(close, CloseReason::Handshake(error));
                return;
            }
        };
        if let Err(rejected) = sink.try_enqueue(driver.region_token(), req.into_shared()) {
            state.close(close, CloseReason::Egress(*rejected.error()));
        }
    }
}

impl<'s, 'w, 'd: 'w, ID: Identity + 'd, H, M, W> app::Requests<'w, 'd, W, ID>
    for Logic<'s, 'd, H, M, ID>
where
    M: Event<'d, H, ID>,
    W: wire::Spec + 'd,
{
    fn drain(
        &self,
        _: &mut session::Connection<'w, 'd, ID, Self, W>,
        requests: &mut request::Requests<'_, '_, 'd, Self::Send, ID>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        let port = self.root;
        if port.io.drain_ready(requests).is_some_and(|sender| {
            port.shared
                .send_plan
                .get()
                .is_some_and(|plan| sender.can_admit(plan))
        }) {
            port.shared.wake_waiter();
        }
    }
}

impl<'s, 'w, 'd: 'w, ID: Identity + 'd, H, M, W> app::Failed<'w, 'd, W, ID>
    for Logic<'s, 'd, H, M, ID>
where
    M: Event<'d, H, ID>,
    W: wire::Spec + 'd,
{
    fn failed(
        &mut self,
        _: attempt::Completion<'_, 'd, ID>,
        _: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.root.shared.wake();
    }
}

impl<'s, 'w, 'd: 'w, ID: Identity + 'd, H, M, W> app::Exhausted<'w, 'd, W, ID>
    for Logic<'s, 'd, H, M, ID>
where
    M: Event<'d, H, ID>,
    W: wire::Spec + 'd,
{
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, ID>,
        cause: open::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.root.shared.exhaust(cause);
    }
}
