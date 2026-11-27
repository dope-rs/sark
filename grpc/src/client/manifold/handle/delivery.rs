use std::ops;

use dope::{core::driver::schedule::ready, core::client};

use crate::{client::receive, message};

struct Fence<'app, 'd: 'app, P: ?Sized + 'app>(client::Bound<'app, 'd, P, ready::Target<'d>>);

impl<P: ?Sized> Drop for Fence<'_, '_, P> {
    fn drop(&mut self) {
        self.0.wake();
    }
}

/// Retains the request's provider and app lifetime until release.
#[must_use = "dropping a delivery releases its response owners and resumes ingress"]
pub struct Delivery<'app, 'd: 'app, P: ?Sized + 'app, T> {
    value: T,
    fence: Fence<'app, 'd, P>,
}

impl<'app, 'd: 'app, P: ?Sized + 'app, T> Delivery<'app, 'd, P, T> {
    pub(in crate::client::manifold) fn new(
        value: T,
        ready: ready::Target<'d>,
        bound: client::Bound<'app, 'd, P>,
    ) -> Self {
        Self {
            value,
            fence: Fence(bound.bind(ready)),
        }
    }

    /// Releases the retained response owners and resumes ingress now.
    pub fn release(self) {
        drop(self);
    }
}

impl<P: ?Sized, T> ops::Deref for Delivery<'_, '_, P, T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.value
    }
}

impl<'app, 'd: 'app, P: ?Sized + 'app>
    Delivery<'app, 'd, P, receive::UnaryResult<'d>>
{
    pub fn into_payload(
        self,
    ) -> Result<Delivery<'app, 'd, P, o3::buffer::segments::Source<'d>>, crate::Status> {
        let value = self.value.into_payload()?;
        Ok(Delivery { value, fence: self.fence })
    }
}

impl<'app, 'd: 'app, P: ?Sized + 'app> receive::Unary
    for Delivery<'app, 'd, P, receive::UnaryResult<'d>>
{
    type Decoded<D: crate::Codec> = Delivery<'app, 'd, P, D::Owned<'d>>;

    fn into_decoded<D: crate::Codec>(
        self,
        codec: &mut D,
    ) -> Result<Self::Decoded<D>, crate::Status> {
        let value = receive::Unary::into_decoded(self.value, codec)?;
        Ok(Delivery { value, fence: self.fence })
    }
}

impl<'app, 'd: 'app, P: ?Sized + 'app> receive::Event
    for Delivery<'app, 'd, P, receive::Response<'d>>
{
    type Decoded<D: crate::Codec> =
        Delivery<'app, 'd, P, receive::Decoded<D::Owned<'d>>>;

    fn into_decoded<D: crate::Codec>(
        self,
        codec: &mut D,
    ) -> Result<Self::Decoded<D>, crate::Status> {
        let value = <_ as receive::Event>::into_decoded(self.value, codec)?;
        Ok(Delivery { value, fence: self.fence })
    }
}

const _: () = {
    use core::mem;

    assert!(
        mem::size_of::<Delivery<'static, 'static, str, ()>>()
            == mem::size_of::<ready::Target<'static>>()
    );
    assert!(
        mem::size_of::<Delivery<'static, 'static, str, message::Frame<'static>>>(
        ) == mem::size_of::<(
            message::Frame<'static>,
            ready::Target<'static>
        )>()
    );
    assert!(
        mem::align_of::<Delivery<'static, 'static, str, message::Frame<'static>>>(
        ) == mem::align_of::<(
            message::Frame<'static>,
            ready::Target<'static>
        )>()
    );
    assert!(
        mem::size_of::<
            Option<Delivery<'static, 'static, str, message::Frame<'static>>>,
        >() == mem::size_of::<
            Delivery<'static, 'static, str, message::Frame<'static>>,
        >()
    );
    assert!(
        mem::size_of::<
            Result<
                Delivery<'static, 'static, str, message::Frame<'static>>,
                crate::Status,
            >,
        >() == mem::size_of::<Result<message::Frame<'static>, crate::Status>>()
    );
};
