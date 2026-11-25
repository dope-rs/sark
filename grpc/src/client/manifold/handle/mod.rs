use std::{mem, task};

use dope::{
    core::driver::{
        route::{Identity, KeyTag},
        schedule::ready::wake::{self, queue, table},
    },
    manifold::client::conn,
    runtime::client,
};
use dope_fiber::{abi, context};
use o3::{base::cell::region, buffer::resident, depot::queue::resident::Fixed};

use crate::client::{
    manifold::{
        channel, error,
        ops::{cancels, send::Upload},
    },
    receive,
};

pub struct Scope<'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity> {
    pub(super) port: &'life channel::Port<'d, ID>,
    pub(super) connection: conn::Id<'d, ID>,
    pub(in crate::client::manifold) bound: client::Bound<'app, 'd, P>,
}

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity> Copy
    for Scope<'app, 'life, 'd, P, ID>
{
}

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity> Clone
    for Scope<'app, 'life, 'd, P, ID>
{
    fn clone(&self) -> Self {
        *self
    }
}

const _: () = {
    assert!(
        mem::size_of::<Scope<'static, 'static, 'static, str, KeyTag<0>>>()
            == mem::size_of::<usize>() + mem::size_of::<conn::Id<'static, KeyTag<0>>>()
    );
    assert!(
        mem::size_of::<Option<Scope<'static, 'static, 'static, str, KeyTag<0>>>>()
            == mem::size_of::<Scope<'static, 'static, 'static, str, KeyTag<0>>>()
    );
};

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity> Scope<'app, 'life, 'd, P, ID> {
    pub(super) const fn new(
        port: &'life channel::Port<'d, ID>,
        conn: conn::Id<'d, ID>,
        bound: client::Bound<'app, 'd, P>,
    ) -> Self {
        Self {
            port,
            connection: conn,
            bound,
        }
    }
}

#[must_use]
pub struct Call<'app, 'life, 'd: 'app, P: ?Sized + 'app, T, ID: Identity>
where
    T: Into<cancels::Call<'d>>,
{
    pub(super) scope: Scope<'app, 'life, 'd, P, ID>,
    pub(super) call: Option<cancels::Registered<T>>,
}

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, T, ID: Identity> Drop
    for Call<'app, 'life, 'd, P, T, ID>
where
    T: Into<cancels::Call<'d>>,
{
    fn drop(&mut self) {
        if let Some(call) = self.call.take() {
            self.scope
                .port
                .shared
                .cancels
                .push(self.scope.connection, call.into_call());
        }
    }
}

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, T, ID: Identity>
    Call<'app, 'life, 'd, P, T, ID>
where
    T: Into<cancels::Call<'d>>,
    Self: Completion<
            'life,
            'd,
            Output = Delivery<'app, 'd, P, receive::Response<resident::Shared<'d>>>,
        >,
{
    pub fn recv<'a, D: crate::Codec + 'a>(
        &'a mut self,
        codec: D,
    ) -> impl abi::Fiber<
        'd,
        Output = Result<
            Delivery<'app, 'd, P, receive::Decoded<D::Owned<resident::Shared<'d>>>>,
            error::Error,
        >,
    > + 'a
    where
        'd: 'a,
    {
        Recv {
            cap: Some(self),
            codec,
            slot: table::Registration::new(),
        }
    }
}

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, T, ID: Identity, O> abi::Fiber<'d>
    for Call<'app, 'life, 'd, P, T, ID>
where
    T: Into<cancels::Call<'d>>
        + Upload<'d, Finished<'app, 'life, P, ID> = O>
        + Unpin,
{
    type Output = Result<O, error::Error>;

    #[inline(always)]
    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, mut context) = call.into_parts();
        this.get_mut()
            .poll_finish(context.as_mut().driver().state_token())
    }
}

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, U, ID: Identity>
    Call<'app, 'life, 'd, P, U, ID>
where
    U: Into<cancels::Call<'d>> + Upload<'d>,
{
    pub fn send<'a, D: crate::Codec + 'a>(
        &'a mut self, codec: D, message: &'a D::Encode,
    ) -> impl abi::Fiber<'d, Output = Result<(), error::Error>> + 'a
    where 'd: 'a {
        Write {
            scope: Some(self.scope),
            stream: &mut self.call,
            codec,
            message,
            slot: queue::Registration::new(),
        }
    }
}

mod bidi;
mod delivery;
mod recv;
pub mod request;
mod response;
mod send;
mod unary;
mod write;

pub use bidi::Bidi;
pub use delivery::Delivery;
use recv::Recv;
pub use response::Response;
pub use send::Send;
pub use unary::Unary;
use write::Write;

pub trait Completion<'life, 'd: 'life> {
    type Output: receive::Event<Storage = resident::Shared<'d>>;

    fn poll(
        &mut self,
        token: &mut region::Token<region::Identity<'d, 1>>,
        lease: &mut table::Registration<'life, 'd>,
        wake: &wake::Waker<'d>,
    ) -> Result<Option<Self::Output>, error::Error>;
}

/// Registration stores the wake target without changing the admission result.
pub(super) fn poll_sender<'target, 'life, 'd, T, ID: Identity>(
    port: &'life channel::Port<'d, ID>,
    wake: &wake::Waker<'d>,
    lease: &mut queue::Registration<'target, 'd, Fixed<1>>,
    result: task::Poll<Result<T, error::Error>>,
) -> task::Poll<Result<T, error::Error>>
where
    'life: 'target,
    'd: 'target,
{
    if result.is_pending() {
        port.shared
            .sender_waiters
            .try_register::<0>(lease, wake)
            .map_err(error::Error::Sender)?;
    }
    result
}
