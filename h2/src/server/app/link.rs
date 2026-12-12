use std::convert::Infallible;

use dope::core::driver::route::Identity;
use dope::manifold::network::{
    listener::conn::Id,
    wire::{self, failure, open, terminal},
};

pub trait Wire<'d, W: wire::Spec, ID: Identity, B> {
    fn open<'w>(&mut self, cause: open::Error<'w, W>)
    where
        'd: 'w;

    fn wire<'w>(&mut self, id: Id<'d, ID>, cause: terminal::Error<'w, W>)
    where
        'd: 'w;

    fn construction(&mut self, cause: B);
}

impl<'d, W, ID: Identity, B> Wire<'d, W, ID, B> for Infallible
where
    W: wire::Spec<OpenFailure = failure::Never, TerminalFailure = failure::Never>,
{
    fn open<'w>(&mut self, _: open::Error<'w, W>)
    where
        'd: 'w,
    {
        match *self {}
    }

    fn wire<'w>(&mut self, _: Id<'d, ID>, _: terminal::Error<'w, W>)
    where
        'd: 'w,
    {
        match *self {}
    }

    fn construction(&mut self, _: B) {
        match *self {}
    }
}
