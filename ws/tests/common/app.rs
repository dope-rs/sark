use std::{cell::Cell, marker::PhantomPinned, ops::ControlFlow};

use sark_ws::{frame, server, server::app::Sink};

pub struct Reply<'a> {
    pub text: &'a str,
    pub _pin: PhantomPinned,
    pub failed: Cell<Option<server::Error>>,
}

impl Sink for Reply<'_> {
    type Capacity = frame::Plan;

    fn message(
        &self,
        message: server::Message<'_>,
        out: server::Single<'_>,
    ) -> Result<ControlFlow<()>, server::Error> {
        if matches!(message, server::Message::Text("ping")) {
            out.try_send(server::Message::Text(self.text))?;
        }
        Ok(ControlFlow::Continue(()))
    }

    fn failed(&self, error: server::Error) {
        self.failed.set(Some(error));
    }
}

pub struct Limited(pub Cell<Option<server::Error>>);

impl Sink for Limited {
    type Capacity = usize;

    fn capacity(&self, _: usize) -> Result<usize, server::Error> {
        Ok(7)
    }

    fn message(
        &self,
        _: server::Message<'_>,
        mut out: server::Response<'_>,
    ) -> Result<ControlFlow<()>, server::Error> {
        out.try_text("ok")?;
        out.try_binary(&[0xff])?;
        out.try_text("!")?;
        Ok(ControlFlow::Continue(()))
    }

    fn failed(&self, error: server::Error) {
        self.0.set(Some(error));
    }
}
