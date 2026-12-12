use std::convert::Infallible;

use sark_core::deadline::{self, control};

use crate::stream;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Deadline {
    Ready,
    Expired,
    Wake,
    Critical,
}

impl Deadline {
    pub fn unpolled<'d, M, S>(mode: &mut control::Project<'_, 'd, M, S, stream::Key>) -> Self
    where
        S: control::State<'d, stream::Key, Due: Into<Infallible>>,
    {
        match mode.poll_due() {
            deadline::Poll::Idle => Self::Ready,
            deadline::Poll::Renewed => Self::Wake,
            deadline::Poll::Expired(due) => match Into::<Infallible>::into(due) {},
        }
    }
}
