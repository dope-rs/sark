use std::fmt;

use o3::buffer::resident::bound;
use sark_http::field::metadata::section::rules;

use crate::{duplex, route::Reject};

pub trait Spec<'d>: duplex::Application<'d> + Sized {
    type Plan: rules::Policy;
    type Egress: bound::Bound + 'd;
    type Target: Copy + 'd;
    type Admission: Into<Reject>;
    type OwnerCause: fmt::Debug;
    type RetireCause: fmt::Debug;
}
