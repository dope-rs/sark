use std::{cell::Cell, ops};

use dope::{core::client, core::driver::schedule::ready};

use crate::{client::receive, message};

struct Fence<'app, 'd: 'app, P: ?Sized + 'app>(
    client::Bound<'app, 'd, P, &'app Cell<Option<ready::Target<'d>>>>,
);

impl<P: ?Sized> Drop for Fence<'_, '_, P> {
    fn drop(&mut self) {
        if let Some(target) = self.0.get() {
            target.wake();
        }
    }
}

/// Retains the request's provider and app lifetime until release.
#[must_use = "dropping a delivery releases its response owners and resumes ingress"]
pub struct Delivery<'app, 'd: 'app, P: ?Sized + 'app, T> {
    value: T,
    fence: Fence<'app, 'd, P>,
}

impl<'app, 'd, P: ?Sized + 'app, T> Delivery<'app, 'd, P, T> {
    pub(in crate::client::manifold) fn new(
        value: T,
        ready: &'app Cell<Option<ready::Target<'d>>>,
        bound: client::Bound<'app, 'd, P>,
    ) -> Self {
        Self {
            value,
            fence: Fence(bound.bind(ready)),
        }
    }

    pub fn into_decoded<D: crate::Codec>(
        self,
        codec: &mut D,
    ) -> Result<Delivery<'app, 'd, P, T::Output>, crate::Status>
    where
        T: receive::Decode<'d, D>,
    {
        Ok(Delivery {
            value: self.value.into_decoded(codec)?,
            fence: self.fence,
        })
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

const _: () = {
    use core::mem;

    assert!(
        mem::size_of::<Delivery<'static, 'static, str, ()>>()
            == mem::size_of::<&Cell<Option<ready::Target<'static>>>>()
    );
    assert!(
        mem::size_of::<Delivery<'static, 'static, str, message::Frame<'static>>>()
            == mem::size_of::<(
                message::Frame<'static>,
                &Cell<Option<ready::Target<'static>>>
            )>()
    );
    assert!(
        mem::align_of::<Delivery<'static, 'static, str, message::Frame<'static>>>()
            == mem::align_of::<(
                message::Frame<'static>,
                &Cell<Option<ready::Target<'static>>>
            )>()
    );
    assert!(
        mem::size_of::<Option<Delivery<'static, 'static, str, message::Frame<'static>>>>()
            == mem::size_of::<Delivery<'static, 'static, str, message::Frame<'static>>>()
    );
    assert!(
        mem::size_of::<
            Result<Delivery<'static, 'static, str, message::Frame<'static>>, crate::Status>,
        >() == mem::size_of::<Result<message::Frame<'static>, crate::Status>>()
    );
};
