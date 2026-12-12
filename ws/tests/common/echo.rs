use std::{cell::Cell, ops};

use dope_test::alloc::{Activity, Tracker};
use sark_ws::{
    frame,
    server::{Error, Message, Single, app::Sink},
};

pub struct Echo<'a> {
    pub calls: &'a Cell<usize>,
    pub repeat: Option<&'a [u8]>,
    pub activity: &'a dyn Fn(Activity),
    pub failed: &'a dyn Fn(Error),
}

impl Sink for Echo<'_> {
    type Capacity = frame::Plan;

    fn capacity(&self, payload: usize) -> Result<frame::Plan, Error> {
        let length = self.repeat.map_or(payload, <[u8]>::len);
        Ok(frame::Plan::new(0x2, true, length, false)?)
    }

    fn message(&self, msg: Message<'_>, resp: Single<'_>) -> Result<ops::ControlFlow<()>, Error> {
        self.calls.set(self.calls.get() + 1);
        let (result, activity) =
            Tracker::activity(|| resp.try_send(self.repeat.map_or(msg, Message::Binary)));
        (self.activity)(activity);
        result?;
        Ok(ops::ControlFlow::Continue(()))
    }

    fn failed(&self, error: Error) {
        (self.failed)(error);
    }
}
