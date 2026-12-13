use dope_core::driver::schedule::ready::node::owner;

use crate::life::{self, session::report::Report};
use crate::manifold;

pub mod limits;

pub trait Spec<'d>: Sized {
    type Conn: Copy + owner::Identity;
    type Wire: Copy;
    type Key: manifold::Key;
    type Fault;
    type Mode: life::Mode<Self::Conn, Self::Wire>;
    type Report: Report<Self::Conn, Self::Wire, Self::Fault>;
    type Timers;
}
