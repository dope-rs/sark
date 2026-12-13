pub mod common;
use common::upgrade::client::{
    ACCEPT, Admit as _, INVALID_FIELDS, REJECTED_FIELD, RETAINED_FIELDS,
};
use dope_test::alloc::Tracker;
use sark_http::{
    h1::{
        field::{Connection, syntax},
        head::{ParseError, line::Version},
    },
    payload::response::status,
};
use sark_ws::{client::Fault, upgrade, upgrade::response::Admission};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn admits_upgrade_lists() {
    for (head, expected) in [
        (b"HTTP/1.1 101 upgraded\r\nConnection: Upgrade\r\nConnection: keep-alive\r\nUpgrade: h2c/1\r\nUpgrade: websocket\r\n".as_slice(), Ok(*ACCEPT)),
        (b"HTTP/1.1 101 upgraded\r\nUpgrade: websocket, h2c/1\r\nConnection: keep-alive\r\nConnection: Upgrade\r\n", Ok(*ACCEPT)),
        (b"HTTP/1.1 101 opaque reason\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nX-Opaque: \xff\r\n", Ok(*ACCEPT)),
        (b"HTTP/1.1 101 upgraded\r\nUpgrade: h2c/1, websocket\r\nUpgrade: custom/2\r\nConnection: keep-alive, Upgrade\r\n", Ok(*ACCEPT)),
        (
            b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket/1\r\nConnection: Upgrade\r\n",
            Err(upgrade::Error::Protocol),
        ),
        (
            b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: close, Upgrade\r\n",
            Err(upgrade::Error::Close),
        ),
    ] {
        let wire = [head, b"Sec-WebSocket-Accept: ", ACCEPT, b"\r\n\r\n"].concat();
        match Tracker::no_alloc(|| wire.try_admit()) {
            Ok(key) => assert_eq!(Ok(key), expected),
            Err(Fault::Handshake(error)) => assert_eq!(Err(error), expected),
            Err(_) => panic!("unexpected opening error"),
        }
    }
}

#[test]
fn exact_field_errors() {
    for (value, error) in INVALID_FIELDS {
        assert_eq!(
            Admission::default().push(b"Upgrade", value),
            Err(upgrade::Error::Field(error)),
        );
    }
}

#[test]
fn failed_field_keeps_state() {
    for (previous, error) in RETAINED_FIELDS {
        let mut fields = Admission::default();
        if let Some(value) = previous {
            fields.push(b"Upgrade", value).expect("initial upgrade");
        }
        assert_eq!(
            fields.push(b"Upgrade", REJECTED_FIELD),
            Err(upgrade::Error::Field(upgrade::FieldError::Slash {
                offset: 15,
            })),
        );
        assert_eq!(
            fields.finish(
                Version::Eleven,
                status::Code::SWITCHING_PROTOCOLS,
                Connection::default()
            ),
            Err(error),
        );
    }
}

#[test]
fn rejects_malformed_fields() {
    let prefix =
        b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n";
    let accept = b"Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n";
    let bad = [
        prefix.as_slice(),
        b"X-Nul: safe\0shadow\r\n",
        accept,
        b"\r\n",
    ]
    .concat();
    assert!(matches!(
        bad.try_admit(),
        Err(Fault::Head(ParseError::Field(syntax::Error::Value { offset, actual: 0 })))
            if bad.get(offset) == Some(&0)
    ));
    let twice = [prefix.as_slice(), accept, accept, b"\r\n"].concat();
    assert!(matches!(
        twice.try_admit(),
        Err(Fault::Head(ParseError::Sink(upgrade::Error::Duplicate(
            upgrade::Header::Accept
        ))))
    ));
}

#[test]
fn splits_keep_admission() {
    use sark_http::{
        h1::head::{Limit, response::State},
        payload::response::Method,
    };
    let head = b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: h2c/1, websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n";
    let mut parser = State::new(
        Vec::new(),
        Method::Other,
        Limit::RESPONSE.with_bytes(16 * 1024),
    );
    let mut fields = Admission::default();
    let mut bytes = head.chunks(1);
    let done = loop {
        let mut progress = parser.progress();
        while let Some(field) = progress.read::<upgrade::Error>().expect("response") {
            fields.push(field.name(), field.value()).expect("field");
        }
        let Some(byte) = bytes.next() else {
            break progress
                .parts()
                .expect("complete response")
                .admit()
                .expect("framing");
        };
        assert!(progress.parts().is_none());
        parser.try_extend(byte).expect("append head");
    };
    assert_eq!(
        fields.finish(done.version(), done.status(), done.control().connection()),
        Ok(*ACCEPT)
    );
}
