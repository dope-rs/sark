use std::convert::Infallible;

use sark_core::manifold::deadline::{self, control};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Deadline {
    Ready,
    Expired,
    Wake,
    Critical,
}

impl Deadline {
    pub fn unpolled<'d, M, S>(mode: &mut control::Project<'_, 'd, M, S, crate::Key>) -> Self
    where
        S: control::State<'d, crate::Key, Due: Into<Infallible>>,
    {
        match mode.poll_expiry() {
            deadline::Poll::Idle => Self::Ready,
            deadline::Poll::Renewed => Self::Wake,
            deadline::Poll::Expired(due) => match Into::<Infallible>::into(due) {},
        }
    }
}
