use std::{fmt, pin::Pin};

use crate::http::field::metadata::section::rules;
use dope_core::driver::schedule::ready::node::owner;
use o3::buffer::resident::bound;

use crate::manifold::duplex;

pub trait Spec<'d>: duplex::Application<'d> + Sized {
    type Plan: rules::Policy;
    type Egress: bound::Bound + 'd;
    type Target: Copy + 'd;
    type Owners: Owners<Self::Target>;

    fn owners(self: Pin<&Self>) -> Pin<&Self::Owners>;
}

pub trait Owners<T> {
    type OwnerCause: fmt::Debug;
    type RetireCause: fmt::Debug;

    fn register(self: Pin<&Self>, owner: owner::Owner<T>) -> Result<(), Self::OwnerCause>;

    fn try_retire(self: Pin<&Self>, owner: owner::Owner<T>) -> Result<(), Self::RetireCause>;

    fn has_work(self: Pin<&Self>, scope: owner::Scope<T>) -> bool;
}
