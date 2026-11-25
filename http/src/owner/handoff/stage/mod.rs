use std::{borrow::Borrow, convert::Infallible};

use crate::request::body;

mod seal;
pub(crate) use seal::Seal;

pub trait Body<'req, 'd: 'req>: Seal + Copy + Borrow<body::Retained<'req, 'd>> {
    type Deferred;
    fn defer(self) -> Self::Deferred;
}

impl<'req, 'd: 'req> Body<'req, 'd> for Infallible {
    type Deferred = Infallible;

    fn defer(self) -> Infallible {
        match self {}
    }
}
