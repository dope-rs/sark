use crate::{
    Egress,
    wire::output::{Header, Written},
};
use dope::manifold::network::listener::conn::{self, write};
use o3::{buffer::resident::bound, mem::slot::Occupied};

pub trait Grant: Sized {
    type Body;
    type Staged;

    fn header(&mut self) -> Header<'_>;
    fn stage<'r, I>(self, body: impl Into<Self::Body>) -> Written<'r, I, Self>;
}

impl<'out, 'turn, 'a, 'w, 'd, X: conn::Spec<'d>, G: bound::Bound> Grant
    for Occupied<'out, Egress<'turn, 'a, 'w, 'd, X, G>>
{
    type Body = X::Body;
    type Staged = write::Staged<'out, 'turn, 'a, 'w, 'd, X, G>;

    fn header(&mut self) -> Header<'_> {
        self.get_mut().header()
    }

    fn stage<'r, I>(self, body: impl Into<Self::Body>) -> Written<'r, I, Self> {
        Written::External(write::Turn::stage(self, body))
    }
}
