//! Protocol-neutral task capabilities owned by a multiplexed application.

use dope_core::driver::schedule::clock::timer::Timer;
use std::{convert::Infallible, ops::ControlFlow, pin::Pin};

pub mod app;
pub mod entry;
pub mod exec;
pub mod response;

pub trait Loan<const DETACHED: bool = false>: Sized {
    type Value;
    type Target: Copy;

    fn value(&mut self) -> Pin<&mut Self::Value>;

    fn discard(self) -> Self::Target;
}

pub struct Handler<'a, 'env, 'd, K, S> {
    pub make: &'a K,
    pub state: &'a &'env S,
    pub timer: &'a Timer<'d>,
}

#[pin_project::pin_project]
#[repr(C)]
pub struct Head<Tag, O, Id> {
    pub tag: Tag,
    pub completed: O,
    pub id: Id,
}

pub struct Body<Tag, S> {
    pub tag: Tag,
    pub stream: S,
}

pub trait Charge<Quotas, const COUNT: usize> {
    fn counters(quotas: &mut Quotas) -> [&mut u32; COUNT];
}

pub trait Storage: Sized {
    type Quotas;

    fn clear_held(self: Pin<&mut Self>) -> ControlFlow<()>;

    fn cancel<R: Loan<Value = Self>>(entry: R, quotas: &mut Self::Quotas) -> R::Target;
}

impl Storage for Infallible {
    type Quotas = ();

    fn clear_held(self: Pin<&mut Self>) -> ControlFlow<()> {
        match *self.as_ref().get_ref() {}
    }

    fn cancel<R: Loan<Value = Self>>(mut entry: R, _: &mut ()) -> R::Target {
        match *entry.value().as_ref().get_ref() {}
    }
}

#[must_use]
pub struct Available<'a, const COUNT: usize>([&'a mut u32; COUNT]);

impl<'a, const COUNT: usize> Available<'a, COUNT> {
    pub fn charge(mut self) -> Quota<'a, COUNT> {
        for left in &mut self.0 {
            **left -= 1;
        }
        Quota(self.0)
    }
}

#[repr(transparent)]
pub struct Quota<'a, const COUNT: usize>([&'a mut u32; COUNT]);

impl<'a, const COUNT: usize> Quota<'a, COUNT> {
    const VALID: () = assert!(COUNT <= 1);

    pub const fn new(counters: [&'a mut u32; COUNT]) -> Self {
        let () = Self::VALID;
        Self(counters)
    }

    pub fn available(counters: [&'a mut u32; COUNT]) -> Option<Available<'a, COUNT>> {
        let () = Self::VALID;
        for left in &counters {
            if **left == 0 {
                return None;
            }
        }
        Some(Available(counters))
    }

    pub fn discard<R: Loan<D>, const D: bool>(self, entry: R) -> R::Target {
        let target = entry.discard();
        self.refund();
        target
    }

    pub fn release(self, entry: impl entry::Vacant) {
        drop(entry);
        self.refund();
    }

    pub fn refund(self) {
        for left in self.0 {
            *left += 1;
        }
    }
}

pub trait StreamSlot<S> {
    type Owner;

    fn insert(self, source: Option<S>) -> Self::Owner;
}

impl<S> StreamSlot<S> for () {
    type Owner = Option<(Infallible, Infallible)>;

    fn insert(self, _: Option<S>) -> Self::Owner {
        None
    }
}

impl<F, S> StreamSlot<S> for (Pin<&mut F>, ()) {
    type Owner = Option<(Infallible, Infallible)>;

    fn insert(self, _: Option<S>) -> Self::Owner {
        None
    }
}

impl<F, Tag, S> StreamSlot<S> for (Pin<&mut F>, (Tag,))
where
    F: From<Body<Tag, S>>,
{
    type Owner = Option<((), ())>;

    fn insert(self, source: Option<S>) -> Self::Owner {
        let (mut place, (tag,)) = self;
        place.set(F::from(Body {
            tag,
            stream: source?,
        }));
        Some(((), ()))
    }
}
