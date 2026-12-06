use sark_http::h1::head::{Admission as _, Limit, ParseError, request::scan};
use sark_ws::upgrade::{self, request::Admission};

pub const BAD_KEY: &[u8] = b"GET / HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Key: bad\r\nSec-WebSocket-Version: 13\r\n\r\n";
pub const BAD_PATH: &[u8] = b"GET /other HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";

#[derive(PartialEq, Eq)]
pub enum Error {
    Decode(ParseError<upgrade::Error>),
    Incomplete { actual: usize },
    Handshake(upgrade::Error),
}

pub trait Admit {
    fn try_admit(&self, path: &str) -> Result<[u8; 28], Error>;
}

impl Admit for [u8] {
    fn try_admit(&self, path: &str) -> Result<[u8; 28], Error> {
        let mut fields: Admission = Admission::default();
        let mut parser = scan::State::new(self, Limit::DEFAULT.with_bytes(self.len()));
        while let Some(field) = parser.read().map_err(Error::Decode)? {
            fields
                .field(field.name(), field.value(), field.value_span())
                .map_err(ParseError::Sink)
                .map_err(Error::Decode)?;
        }
        let scan::Progress::Complete(head) = parser.finish() else {
            return Err(Error::Incomplete { actual: self.len() });
        };
        let (method, target) = head.line();
        fields
            .finish(
                method,
                target,
                head.version(),
                head.admission().body(),
                head.connection(),
                path.as_bytes(),
            )
            .map_err(Error::Handshake)
    }
}
