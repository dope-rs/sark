use std::{cell::Cell, ops};

use sark_ws::{
    frame,
    server::{Error, Message, Single, app::Sink},
};

#[derive(Default)]
pub struct Echo<'a> {
    pub calls: Cell<usize>,
    pub repeat: Option<&'a [u8]>,
    pub faults: Cell<usize>,
    pub failure: Cell<Option<Error>>,
}

impl Sink for &Echo<'_> {
    type Capacity = frame::Plan;

    fn capacity(&self, payload: usize) -> Result<frame::Plan, Error> {
        let length = self.repeat.map_or(payload, <[u8]>::len);
        Ok(frame::Plan::new(0x2, true, length, false)?)
    }

    fn message(&self, msg: Message<'_>, resp: Single<'_>) -> Result<ops::ControlFlow<()>, Error> {
        self.calls.set(self.calls.get() + 1);
        resp.try_send(self.repeat.map_or(msg, Message::Binary))?;
        Ok(ops::ControlFlow::Continue(()))
    }

    fn failed(&self, error: Error) {
        self.faults.set(self.faults.get() + 1);
        self.failure.set(Some(error));
    }
}
