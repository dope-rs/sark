//! Protocol-neutral task capabilities owned by a multiplexed application.

use dope_core::driver::schedule::clock::timer::Timer;

pub mod app;
pub mod response;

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

pub struct Body<Tag, S, Held = bool> {
    pub tag: Tag,
    pub held: Held,
    pub stream: S,
}

pub trait Charge<Quotas, const COUNT: usize> {
    fn counters(quotas: &mut Quotas) -> [&mut u32; COUNT];
}
