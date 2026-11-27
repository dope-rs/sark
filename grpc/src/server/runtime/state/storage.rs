use std::ops::ControlFlow;

use sark_h2::server::app::Capacity;

use crate::server::config::Limits;
use super::{Error, Store, Timing};

pub mod raw;

pub trait Storage<'r, 'd, T, P: Timing<'d>>: private::Sealed + Sized {
    fn try_new(limits: &Limits, capacity: Capacity, buffered: bool) -> Result<Self, Error>;

    fn get(&self) -> Option<&Store<'r, 'd, T, P>>;

    fn entry(&mut self) -> ControlFlow<(&mut Self, Capacity), &mut Store<'r, 'd, T, P>>;

    fn insert(&mut self, value: Store<'r, 'd, T, P>) -> &mut Store<'r, 'd, T, P>;
}

impl<'r, 'd, T, P: Timing<'d>> Storage<'r, 'd, T, P> for Store<'r, 'd, T, P> {
    fn try_new(limits: &Limits, capacity: Capacity, buffered: bool) -> Result<Self, Error> {
        Store::try_new(limits, capacity, buffered)
    }

    fn get(&self) -> Option<&Self> {
        Some(self)
    }

    fn entry(&mut self) -> ControlFlow<(&mut Self, Capacity), &mut Self> {
        ControlFlow::Continue(self)
    }

    fn insert(&mut self, value: Self) -> &mut Self {
        *self = value;
        self
    }
}

impl<'r, 'd, T, P: Timing<'d>> Storage<'r, 'd, T, P> for raw::Lazy<Store<'r, 'd, T, P>> {
    fn try_new(_: &Limits, capacity: Capacity, _: bool) -> Result<Self, Error> {
        Ok(Self::Cold(capacity))
    }

    fn get(&self) -> Option<&Store<'r, 'd, T, P>> {
        match self {
            Self::Ready(value) => Some(value),
            Self::Cold(_) => None,
        }
    }

    fn entry(&mut self) -> ControlFlow<(&mut Self, Capacity), &mut Store<'r, 'd, T, P>> {
        match self {
            Self::Ready(value) => ControlFlow::Continue(value),
            Self::Cold(capacity) => {
                let capacity = *capacity;
                ControlFlow::Break((self, capacity))
            }
        }
    }

    fn insert(&mut self, value: Store<'r, 'd, T, P>) -> &mut Store<'r, 'd, T, P> {
        raw::Lazy::insert(self, value)
    }
}

mod private {
    pub trait Sealed {}
    impl<T, P: crate::server::service::timers::Policy> Sealed for super::Store<'_, '_, T, P> {}
    impl<T, P: crate::server::service::timers::Policy> Sealed
        for super::raw::Lazy<super::Store<'_, '_, T, P>> {}
}
