use crate::ws::{self, both};
use std::{cell, pin, task};

/// a message of ours; given up behind its beginning, it goes whole with what follows it
#[must_use = "an operation does nothing unless it is awaited"]
pub struct Say<'a> {
    pub(super) both: &'a cell::RefCell<both::Both>,
    pub(super) text: Option<&'a str>,
}

impl dope_fiber::Op for Say<'_> {
    type Output = Result<(), ws::Over>;

    fn poll(
        mut self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Self::Output> {
        use std::task::ready;
        let mut both = self.both.borrow_mut();
        ready!(both.flush(turn))?;
        let Some(text) = self.text.take() else {
            return task::Poll::Ready(Ok(()));
        };
        both.say(text);
        both.flush(turn)
    }
}
