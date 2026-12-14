use std::{marker::PhantomData, mem};

use crate::http::{field::date, payload::response::Method};

#[derive(Clone, Copy)]
pub struct Policy {
    pub mode: Mode,
}

impl Policy {
    pub const PLAIN: Self = Self::new(Mode::Plain);

    pub const fn new(mode: Mode) -> Self {
        Self { mode }
    }

    pub const fn allows_gzip(&self) -> bool {
        matches!(self.mode, Mode::Gzip | Mode::RequiredGzip)
    }

    pub const fn is_required(&self) -> bool {
        matches!(self.mode, Mode::RequiredGzip)
    }
}

#[derive(Clone, Copy)]
#[repr(u8)]
pub enum Mode {
    Plain,
    Gzip,
    RequiredGzip,
}

const _: () = assert!(mem::size_of::<Policy>() == mem::size_of::<bool>());

#[doc(hidden)]
pub trait PolicyOf {
    type Stamp: date::Value;
    const POLICY: Policy;
    const METHOD: Method = Method::Other;
}

impl PolicyOf for () {
    type Stamp = date::Stamp;
    const POLICY: Policy = Policy::PLAIN;
}

#[doc(hidden)]
pub struct Mounted<R, const METHOD: u8>(PhantomData<fn() -> R>);

impl<R, const METHOD: u8> Default for Mounted<R, METHOD> {
    fn default() -> Self {
        Self(PhantomData)
    }
}

impl<R: PolicyOf, const METHOD: u8> PolicyOf for Mounted<R, METHOD> {
    type Stamp = R::Stamp;
    const POLICY: Policy = R::POLICY;
    const METHOD: Method = match METHOD {
        value if value == Method::Head as u8 => Method::Head,
        value if value == Method::Connect as u8 => Method::Connect,
        _ => Method::Other,
    };
}
