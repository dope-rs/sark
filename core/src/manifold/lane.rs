use crate::life::{self, session::report::Report};

pub trait Spec<'d>: Sized {
    type Conn: Copy;
    type Wire: Copy;
    type Key: Copy;
    type Fault;
    type Mode: life::Mode<Self::Conn, Self::Wire>;
    type Report: Report<Self::Conn, Self::Wire, Self::Fault>;
    type Timers;
    type Streams;
}
