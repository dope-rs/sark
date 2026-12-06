use dope_quic::stream::send::Buffer;
use sark_http::field;
use sark_http::field::metadata::block;
use sark_http::literal;

use crate::common::{
    conn::{build::Fields as _, next_event, payload::Write as _},
    field::entry,
    stream::Stream as _,
};

pub mod common;

use std::mem::size_of;

use dope_quic::wire::{stream::Id, varint::VarInt};
use sark_core::manifold::stream::Boundary;
use sark_h3::{
    conn::{
        Connection, INLINE_PREFIX_CAPACITY,
        event::{Event, Role},
        io::{Receive, Send},
        output::Content,
    },
    frame::{Header, Payload, TYPE_DATA, TYPE_HEADERS, TYPE_PUSH_PROMISE},
};

const UPLOAD: [field::Entry<'static>; 4] = [
    literal!(entry(b":method", b"POST")),
    literal!(entry(b":scheme", b"https")),
    literal!(entry(b":authority", b"example.test")),
    literal!(entry(b":path", b"/upload")),
];

#[test]
fn owned_data_segments() {
    let stream = Id::ZERO;
    let mut sender =
        Connection::<_, _, block::Plan>::new().expect("fixed owned-payload scenario must succeed");
    let body = b"owned response body".to_vec();
    let body_ptr = body.as_ptr();

    Send::new(&mut sender)
        .owned(stream, body, Boundary::End)
        .expect("fixed owned-payload scenario must succeed");

    let write = sender
        .events()
        .poll_write()
        .expect("fixed owned-payload scenario must succeed")
        .expect("fixed owned-payload scenario must succeed");
    assert_eq!(size_of::<sark_h3::frame::Prefix>(), 32);
    assert!(matches!(
        &write.content,
        Content::Data { length, payload: Some(Buffer::Owned(_)) } if length.get() == 19
    ));
    let boundary = write.boundary();
    if let Content::Data {
        payload: Some(Buffer::Owned(body)),
        ..
    } = write.content
    {
        assert_eq!(body.as_ptr(), body_ptr);
        assert_eq!(body, b"owned response body");
        assert!(matches!(boundary, Boundary::End));
    }
}

#[test]
fn inline_data_boundary() {
    let body = [b'x'; INLINE_PREFIX_CAPACITY - 1];
    for len in [body.len() - 1, body.len()] {
        let mut conn = Connection::<_, _, block::Plan>::new().expect("connection");
        let payload = Buffer::inline(&body[..len]).expect("inline body");
        let charge = conn
            .reply()
            .send(Id::ZERO, payload, Boundary::End)
            .map_err(|(error, _)| error)
            .expect("DATA admission");
        let write = conn.events().poll_write().expect("output").expect("DATA");
        assert!(matches!(write.boundary(), Boundary::End));
        assert_eq!(write.charge(), Some(charge));
        assert_eq!(
            matches!(&write.content, Content::Wire { payload: None, .. }),
            len + 2 <= INLINE_PREFIX_CAPACITY
        );
        let wire = write.try_bytes().expect("wire bytes");
        assert_eq!(wire[..2], [0, len as u8]);
        assert_eq!(wire[2..], body[..len]);
    }
}

#[test]
fn small_fields_inline() {
    let stream = Id::ZERO;
    let mut sender =
        Connection::<_, _, block::Plan>::new().expect("fixed owned-payload scenario must succeed");

    let charge = Send::new(&mut sender)
        .headers(
            stream,
            [
                literal!(entry(b":status", b"200")),
                literal!(entry(b"content-type", b"text/plain")),
            ],
            Boundary::More,
        )
        .expect("fixed owned-payload scenario must succeed");

    let write = sender
        .events()
        .poll_write()
        .expect("fixed owned-payload scenario must succeed")
        .expect("fixed owned-payload scenario must succeed");
    assert_eq!(write.charge(), Some(charge));
    assert!(matches!(&write.content, Content::Wire { .. }));
    if let Content::Wire { prefix, payload } = write.content {
        let frame = Header::parse(&prefix).expect("fixed owned-payload scenario must succeed");
        assert!(frame.kind == TYPE_HEADERS);
        assert!(matches!(&prefix, sark_h3::frame::Prefix::Inline(_)));
        assert_eq!(frame.length.get() as usize, prefix.len() - frame.header_len);
        assert!(payload.is_none());
    }
}

#[test]
fn large_fields_segmented() {
    let stream = Id::ZERO;
    let mut sender =
        Connection::<_, _, block::Plan>::new().expect("fixed owned-payload scenario must succeed");
    let value = [b'x'; INLINE_PREFIX_CAPACITY];

    let charge = Send::new(&mut sender)
        .headers(
            stream,
            [
                literal!(entry(b":status", b"200")),
                entry(b"x-large", &value).expect("field fixture"),
            ],
            Boundary::More,
        )
        .expect("fixed owned-payload scenario must succeed");

    let write = sender
        .events()
        .poll_write()
        .expect("fixed owned-payload scenario must succeed")
        .expect("fixed owned-payload scenario must succeed");
    assert_eq!(write.charge(), Some(charge));
    assert!(matches!(&write.content, Content::Wire { .. }));
    if let Content::Wire { prefix, payload } = write.content {
        let frame = Header::parse(&prefix).expect("fixed owned-payload scenario must succeed");
        let fields = payload.expect("large QPACK field line owns its segment");
        assert!(matches!(&prefix, sark_h3::frame::Prefix::Inline(_)));
        assert_eq!(
            frame.length.get() as usize,
            prefix.len() - frame.header_len + fields.len()
        );
    }
}

#[test]
fn small_push_inline() {
    let stream = Id::ZERO;
    let mut sender =
        Connection::<_, _, block::Plan>::new().expect("fixed owned-payload scenario must succeed");
    sender.allow_push(Role::Server, 64).expect("push grant");

    let charge = Send::new(&mut sender)
        .promise(
            stream,
            64,
            [
                literal!(entry(b":method", b"GET")),
                literal!(entry(b":path", b"/asset")),
            ],
        )
        .expect("fixed owned-payload scenario must succeed");

    let write = sender
        .events()
        .poll_write()
        .expect("fixed owned-payload scenario must succeed")
        .expect("fixed owned-payload scenario must succeed");
    assert_eq!(write.charge(), Some(charge));
    assert!(matches!(&write.content, Content::Wire { .. }));
    if let Content::Wire { prefix, payload } = write.content {
        let frame = Header::parse(&prefix).expect("fixed owned-payload scenario must succeed");
        assert!(frame.kind == TYPE_PUSH_PROMISE);
        assert!(matches!(&prefix, sark_h3::frame::Prefix::Inline(_)));
        let (push_id, id_len) = VarInt::decode(&prefix[frame.header_len..])
            .expect("fixed owned-payload scenario must succeed");
        assert_eq!(push_id.get(), 64);
        assert!(prefix.len() > frame.header_len + id_len);
        assert_eq!(frame.length.get() as usize, prefix.len() - frame.header_len);
        assert!(payload.is_none());

        assert!(matches!(
            Payload::parse(&prefix, usize::MAX),
            Ok((Payload::PushPromise { push_id, block: _ }, _)) if push_id.get() == 64
        ));
    }
}

#[test]
fn owned_event_keeps_alloc() {
    let stream = Id::ZERO;
    let mut sender = Connection::<_, _, block::Response>::new()
        .expect("fixed owned-payload scenario must succeed");
    let mut receiver = Connection::<_, _, block::Plan>::new().expect("request server");
    UPLOAD
        .try_deliver(&mut sender, &mut receiver)
        .expect("request HEADERS bytes");

    Send::new(&mut sender)
        .data(stream, b"transport-owned", Boundary::More)
        .expect("fixed owned-payload scenario must succeed");
    let wire = sender
        .events()
        .poll_write()
        .expect("fixed owned-payload scenario must succeed")
        .expect("fixed owned-payload scenario must succeed")
        .try_bytes()
        .expect("H3 wire bytes");
    let head_len = Header::parse(&wire)
        .expect("fixed owned-payload scenario must succeed")
        .header_len;
    let data_ptr = wire.as_ptr().wrapping_add(head_len);

    Receive::new(&mut receiver)
        .append(stream, wire, Boundary::More)
        .expect("fixed owned-payload scenario must succeed");

    let Some(Event::Data {
        data: Some(data), ..
    }) = next_event(&mut receiver).expect("fixed owned-payload scenario must succeed")
    else {
        panic!("complete DATA frame emits one data event");
    };
    let mut segments = (&data).into_iter();
    let segment = segments
        .next()
        .expect("fixed owned-payload scenario must succeed");
    assert_eq!(segment, b"transport-owned");
    assert_eq!(segment.as_ptr(), data_ptr);
    assert!(segments.next().is_none());
}

#[test]
fn fragment_keeps_alloc() {
    let stream = Id::ZERO;
    let mut receiver;
    {
        let mut sender = Connection::<_, _, block::Response>::new().expect("request client");
        receiver = Connection::<_, _, block::Plan>::new().expect("request server");
        UPLOAD
            .try_deliver(&mut sender, &mut receiver)
            .expect("request HEADERS bytes");
    }
    let mut wire = Vec::with_capacity(128);
    Payload::encode(TYPE_DATA, b"fragmented-body", &mut wire)
        .expect("fixed owned-payload scenario must succeed");
    let head_len = Header::parse(&wire)
        .expect("fixed owned-payload scenario must succeed")
        .header_len;
    let tail = wire.split_off(head_len + 3);
    let data_ptr = wire.as_ptr().wrapping_add(head_len);
    let tail_ptr = tail.as_ptr();

    Receive::new(&mut receiver)
        .append(stream, wire, Boundary::More)
        .expect("fixed owned-payload scenario must succeed");
    let Some(Event::Data {
        data: Some(first), ..
    }) = next_event(&mut receiver).expect("first fragment event")
    else {
        panic!("DATA streams before the entire frame arrives");
    };
    let mut segments = (&first).into_iter();
    let data = segments.next().expect("first fragment");
    assert_eq!(data, b"fra");
    assert_eq!(data.as_ptr(), data_ptr);
    assert!(segments.next().is_none());
    Receive::new(&mut receiver)
        .append(stream, tail, Boundary::More)
        .expect("fixed owned-payload scenario must succeed");

    let Some(Event::Data {
        data: Some(data), ..
    }) = next_event(&mut receiver).expect("fixed owned-payload scenario must succeed")
    else {
        panic!("the remaining DATA emits a second event");
    };
    let mut segments = (&data).into_iter();
    let second = segments
        .next()
        .expect("fixed owned-payload scenario must succeed");
    assert_eq!(second, b"gmented-body");
    assert_eq!(second.as_ptr(), tail_ptr);
    assert!(segments.next().is_none());
}

#[test]
fn adjacent_events_share() {
    let stream = Id::ZERO;
    let mut receiver;
    {
        let mut sender = Connection::<_, _, block::Response>::new().expect("request client");
        receiver = Connection::<_, _, block::Plan>::new().expect("request server");
        UPLOAD
            .try_deliver(&mut sender, &mut receiver)
            .expect("request HEADERS bytes");
    }
    let first = vec![b'a'; 300];
    let second = vec![b'b'; 300];
    let mut wire = Vec::with_capacity(640);
    Payload::encode(TYPE_DATA, &first, &mut wire)
        .expect("fixed owned-payload scenario must succeed");
    let offset = wire.len();
    Payload::encode(TYPE_DATA, &second, &mut wire)
        .expect("fixed owned-payload scenario must succeed");
    let first_h = Header::parse(&wire)
        .expect("fixed owned-payload scenario must succeed")
        .header_len;
    let second_h = Header::parse(&wire[offset..])
        .expect("fixed owned-payload scenario must succeed")
        .header_len;
    let base = wire.as_ptr();

    Receive::new(&mut receiver)
        .append(stream, wire, Boundary::More)
        .expect("fixed owned-payload scenario must succeed");

    let Some(Event::Data {
        data: Some(first), ..
    }) = next_event(&mut receiver).expect("fixed owned-payload scenario must succeed")
    else {
        panic!("first frame emits the first data event");
    };
    let Some(Event::Data {
        data: Some(second), ..
    }) = next_event(&mut receiver).expect("fixed owned-payload scenario must succeed")
    else {
        panic!("second frame emits the second data event");
    };
    let first = (&first)
        .into_iter()
        .next()
        .expect("fixed owned-payload scenario must succeed");
    let second = (&second)
        .into_iter()
        .next()
        .expect("fixed owned-payload scenario must succeed");
    assert_eq!(first.as_ptr(), base.wrapping_add(first_h));
    assert_eq!(second.as_ptr(), base.wrapping_add(offset + second_h));
}
