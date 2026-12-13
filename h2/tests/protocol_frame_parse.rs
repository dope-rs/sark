pub mod common;

use common::protocol::session::Frame;
use sark_h2::{
    frame::{
        Ack,
        controls::Settings,
        numbers::{Flags, Increment, ParseError, Type},
        payload::{Payload, Ping, WindowUpdate},
    },
    stream::Id,
};

#[test]
fn size_precedes_protocol() {
    for (kind, stream, expected) in [
        (Type::Ping, 1, 8),
        (Type::Priority, 0, 5),
        (Type::RstStream, 0, 4),
        (Type::WindowUpdate, 1, 4),
    ] {
        let actual = expected - 1;
        let head = Frame::try_header(actual, kind, 0, stream).expect("frame");
        let mut wire = [0; 16];
        wire[..9].copy_from_slice(&head.wire_bytes());
        assert_eq!(
            Payload::parse(&wire[..9 + actual]).err(),
            Some(ParseError::FrameSize {
                kind,
                actual,
                expected
            })
        );
    }
    for (ack, flag, stream, actual) in [(Ack::Complete, Flags::ACK, 0, 6), (Ack::Required, 0, 3, 5)]
    {
        let head = Frame::try_header(actual, Type::Settings, flag, stream).expect("settings");
        assert_eq!(
            Settings::parse(head, &[0; 6][..actual]).err(),
            Some(ParseError::SettingsSize { actual, ack })
        );
    }
}

#[test]
fn parse_need_more() {
    let f = Ping {
        ack: Ack::Required,
        opaque: [9u8; 8],
    };
    let mut out = Vec::new();
    Payload::Ping(f).encode(&mut out).expect("frame allocation");
    assert!(
        Payload::parse(&out[..out.len() - 1])
            == Err(ParseError::Need {
                actual: 16,
                required: 17,
            })
    );
}

#[test]
fn parse_two() {
    let mut out = Vec::new();
    Payload::Ping(Ping {
        ack: Ack::Required,
        opaque: [1u8; 8],
    })
    .encode(&mut out)
    .expect("frame allocation");
    let first = out.len();
    Payload::WindowUpdate(WindowUpdate {
        stream_id: Id::CONNECTION,
        increment: Increment::new(1024).expect("fixture domain"),
    })
    .encode(&mut out)
    .expect("frame allocation");
    let result = Payload::parse(&out);
    let (f1, n1) = result.expect("valid frame fixture must parse");
    assert_eq!(n1, first);
    assert!(matches!(f1, Payload::Ping(p) if p.opaque == [1u8; 8]));
    let result = Payload::parse(&out[n1..]);
    let (f2, n2) = result.expect("valid frame fixture must parse");
    assert_eq!(n1 + n2, out.len());
    assert!(matches!(f2, Payload::WindowUpdate(w) if w.increment.get() == 1024));
}
