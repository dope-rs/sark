use std::fmt;

use crate::{decode, duplex};

pub trait Spec<'d>: decode::Decode<'d, Egress: 'd> + duplex::Application<'d> + Sized {
    type Target: Copy + 'd;
    type Admission;
    type OwnerCause: fmt::Debug;
    type RetireCause: fmt::Debug;
}
