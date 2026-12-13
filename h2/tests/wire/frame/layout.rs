use crate::common::protocol::session::{Frame, SELF_DEPENDENT_HEADERS};
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    frame::{
        self,
        controls::Priority,
        layout::{self, Data, Header, Headers, Sharing},
        numbers::{Flags, ParseError, Type},
        payload::Payload,
    },
    stream::Id,
};

#[test]
fn self_dependency() {
    let head = Frame::try_header(5, Type::Priority, 0, 1).expect("priority");
    let stream = Id::FIRST_CLIENT;
    let bytes = &SELF_DEPENDENT_HEADERS[frame::HEADER_LEN..];
    let priority = layout::Priority {
        sharing: Sharing::Shared,
        dependency: stream,
        weight: 0,
    };
    for error in [
        Payload::parse(SELF_DEPENDENT_HEADERS).err(),
        Headers::new(
            stream,
            Boundary::More,
            frame::Block::End,
            Some(priority),
            &[],
        )
        .err(),
        Priority::parse(head, &bytes[..5]).err(),
    ] {
        assert_eq!(
            error,
            Some(ParseError::Dependency {
                stream,
                dependency: stream
            })
        );
    }
}

#[test]
fn header_wire() {
    let head = Frame::try_header(0x010203, Type::Headers, 0x25, 0x0a_0b_0c_0d).expect("header");
    let wire = head.wire_bytes();
    assert_eq!(wire, [1, 2, 3, 1, 0x25, 0x0a, 0x0b, 0x0c, 0x0d]);
    assert!(Header::parse(&wire) == Ok(head));

    let max = Header::parse(&[0, 0, 0, 6, 0, 255, 255, 255, 255]).expect("reserved bit");
    assert_eq!(max.stream_id.into_u32(), 0x7fff_ffff);
    assert_eq!(
        Header::parse(&[0; 8]).err(),
        Some(ParseError::Need {
            actual: 8,
            required: 9
        })
    );
    assert_eq!(
        Header::parse(&[0, 0, 0, 255, 0, 0, 0, 0, 0]).err(),
        Some(ParseError::BadType(255))
    );
}

#[test]
fn rejects_stream_zero() {
    for (kind, body) in [
        (Type::Data, b"x".as_slice()),
        (Type::Priority, &[0; 5]),
        (Type::RstStream, &[0; 4]),
        (Type::PushPromise, &[0, 0, 0, 1]),
        (Type::Continuation, &[]),
    ] {
        let head = Frame::try_header(body.len(), kind, 0, 0).expect("header");
        let mut wire = [0; 14];
        wire[..9].copy_from_slice(&head.wire_bytes());
        let len = 9 + body.len();
        wire[9..len].copy_from_slice(body);
        assert_eq!(
            Payload::parse(&wire[..len]).err(),
            Some(ParseError::Stream {
                kind,
                actual: Id::CONNECTION
            })
        );
    }
}

#[test]
fn data_padding() {
    let wire = b"\0\0\x07\0\x09\0\0\0\x05\x03abc\0\0\0";
    let (Payload::Data(data), used) = Payload::parse(wire).expect("data") else {
        panic!("data");
    };
    assert_eq!(used, wire.len());
    assert_eq!(data.payload(), b"abc");
    assert_eq!(data.boundary(), Boundary::End);
    assert_eq!(data.stream_id().into_u32(), 5);

    let head = Frame::try_header(3, Type::Data, Flags::PADDED, 1).expect("header");
    assert_eq!(
        Data::parse(head, &[10, 1, 2]).err(),
        Some(ParseError::Padding {
            actual: 3,
            required: 11
        })
    );
}

#[test]
fn headers_priority_padded() {
    let headers = Headers::new(
        Id::new(11).expect("stream"),
        Boundary::End,
        frame::Block::End,
        Some(layout::Priority {
            sharing: Sharing::Exclusive,
            dependency: Id::new(5).expect("dependency"),
            weight: 200,
        }),
        b"\x82\x86\x84\x40\x88block",
    )
    .expect("headers");
    let wire = b"\0\0\x14\x01\x2d\0\0\0\x0b\x04\x80\0\0\x05\xc8\x82\x86\x84\x40\x88block\0\0\0\0";
    let (parsed, used) = Payload::parse(wire).expect("padded");
    assert_eq!(used, wire.len());
    assert!(parsed == Payload::Headers(headers));
}
