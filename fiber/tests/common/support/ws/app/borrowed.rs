use dope_test::harness::{observe::Trace, signals::LocalGateRef};
use sark_ws::client::{self, Message, send::Sender};

pub enum Event {
    Opened,
    Message(bool),
    Closed(client::Closed),
    Dropped,
}

pub struct Borrowed<'a> {
    pub events: &'a Trace<Event, 4>,
    pub closed: LocalGateRef<'a>,
}

impl<'d> client::Egress<'d> for Borrowed<'_> {
    fn open(&mut self, _: &mut Sender<'_, 'd>) {
        self.events.record(Event::Opened);
    }

    fn message(&mut self, message: Message<'_>) {
        self.events
            .record(Event::Message(matches!(message, Message::Pong(b"loan"))));
    }

    fn close(&mut self, closed: client::Closed) {
        self.events.record(Event::Closed(closed));
        self.closed.hit();
    }
}

impl Drop for Borrowed<'_> {
    fn drop(&mut self) {
        self.events.record(Event::Dropped);
    }
}
