use dope_test::harness::signals::LocalGate;
use sark_ws::{
    client::{self, send::Sender},
    inbound::Close,
};

#[derive(Default)]
pub enum Open<'a> {
    #[default]
    Wait,
    Close(Close<'a>),
    Fill(Close<'a>),
}

#[derive(Default)]
pub struct Closing<'a> {
    pub open: Open<'a>,
    pub opened: LocalGate,
    pub closed: LocalGate,
    pub messages: LocalGate,
}

impl<'d> client::Egress<'d> for &Closing<'_> {
    fn open(&mut self, send: &mut Sender<'_, 'd>) {
        match self.open {
            Open::Wait => {}
            Open::Close(close) => {
                assert!(send.close(close).is_ok());
                assert!(matches!(send.binary(b"late"), Err(client::Error::Closing)));
            }
            Open::Fill(close) => {
                let error = loop {
                    if let Err(error) = send.binary(b"x") {
                        break error;
                    }
                };
                assert!(matches!(error, client::Error::Admission(_)));
                assert!(matches!(
                    send.close(close),
                    Err(client::Error::Admission(_))
                ));
            }
        }
        self.opened.handle().hit();
    }

    fn message(&mut self, _: client::Message<'_>) {
        self.messages.handle().hit();
    }

    fn close(&mut self, closed: client::Closed) {
        if !matches!(self.open, Open::Fill(_)) {
            assert!(matches!(
                closed,
                client::Closed {
                    reason: client::CloseReason::RemoteClose { code: None, .. },
                    transmit: None,
                }
            ));
        }
        self.closed.handle().hit();
    }
}
