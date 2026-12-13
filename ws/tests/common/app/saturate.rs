use dope_test::harness::{observe::Trace, signals::LocalGate};
use sark_ws::client::{self, Message, send::Sender};

pub const SATURATING_PAYLOAD: usize = 4 * 1024 * 1024;
pub const FRAME_PAYLOAD: usize = SATURATING_PAYLOAD / 2;
pub const FRAGMENTS: [u8; 377] = [0x5a; 377];

#[derive(Default)]
pub struct Saturating {
    pub ping: LocalGate,
    pub close: LocalGate,
    pub reason: Trace<client::Closed, 1>,
}

impl<'d> client::Egress<'d> for &Saturating {
    fn open(&mut self, send: &mut Sender<'_, 'd>) {
        let data = vec![0x5a; SATURATING_PAYLOAD + 1];
        assert!(matches!(
            send.binary(&data),
            Err(client::Error::Payload { actual, maximum: SATURATING_PAYLOAD }) if actual == data.len()
        ));
        assert!(send.binary(&data[..SATURATING_PAYLOAD]).is_ok());
    }

    fn message(&mut self, msg: Message<'_>) {
        if let Message::Ping(data) = msg {
            assert_eq!(data, b"causal");
            self.ping.handle().hit();
        }
    }

    fn close(&mut self, closed: client::Closed) {
        self.reason.record(closed);
        self.close.handle().hit();
    }
}
