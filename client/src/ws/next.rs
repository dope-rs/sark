use crate::ws::{self, both};
use std::{cell, pin, task};

/// a message of the server
#[must_use = "an operation does nothing unless it is awaited"]
pub struct Next<'a>(pub(super) &'a cell::RefCell<both::Both>);

impl dope_fiber::Op for Next<'_> {
    type Output = Result<Option<String>, ws::Over>;

    fn poll(
        self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Self::Output> {
        self.0.borrow_mut().next(turn)
    }
}
