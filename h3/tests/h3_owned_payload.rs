use dope_quic::stream::send::Buffer;
use sark_http::field;
use sark_http::field::metadata::block;
use sark_http::literal;

use crate::common::{
    conn::{bridge::Pair, build::Fields as _, next_event, payload::Write as _},
    field::entry,
    stream::Stream as _,
};

pub mod common;

use std::{
    mem::{MaybeUninit, size_of},
    time::{Duration, Instant},
};

use dope_quic::wire::{stream::Id, varint::VarInt};
use o3::buffer::{hold, pool::Pool, resident, storage::Shared};
use sark_core::{manifold::stream::Boundary, route::fault::Full};
use sark_h3::{
    conn::{
        Connection, Error, INLINE_PREFIX_CAPACITY,
        event::{Event, Role},
        io::{Receive, Send},
        options,
        output::Content,
    },
    frame::{Header, Payload, Prefix, TYPE_DATA, TYPE_HEADERS, TYPE_PUSH_PROMISE},
    manifold::Session,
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
    assert_eq!(size_of::<Prefix>(), 32);
    assert_eq!(write.boundary(), Boundary::End);
    let Content::Data {
        length,
        payload: Some(Buffer::Owned(body)),
    } = write.content
    else {
        panic!("owned");
    };
    assert_eq!(length.get(), 19);
    assert_eq!(body.as_ptr(), body_ptr);
    assert_eq!(body, b"owned response body");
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
fn field_storage() {
    let value = [b'x'; INLINE_PREFIX_CAPACITY];
    let status = literal!(entry(b":status", b"200"));
    for (kind, fields, split) in [
        (
            TYPE_HEADERS,
            [status, literal!(entry(b"content-type", b"text/plain"))],
            false,
        ),
        (
            TYPE_HEADERS,
            [status, entry(b"x-large", &value).expect("large")],
            true,
        ),
        (
            TYPE_PUSH_PROMISE,
            [
                literal!(entry(b":method", b"GET")),
                literal!(entry(b":path", b"/asset")),
            ],
            false,
        ),
    ] {
        let mut conn = Connection::<_, _, block::Plan>::new().expect("sender");
        let charge = if kind == TYPE_HEADERS {
            Send::new(&mut conn).headers(Id::ZERO, fields, Boundary::More)
        } else {
            conn.allow_push(Role::Server, 64).expect("push grant");
            Send::new(&mut conn).promise(Id::ZERO, 64, fields)
        }
        .expect("field section");
        let write = conn.events().poll_write().expect("output").expect("frame");
        assert_eq!(write.charge(), Some(charge));
        let Content::Wire { prefix, payload } = write.content else {
            panic!("wire");
        };
        assert!(matches!(prefix, Prefix::Inline(_)));
        let frame = Header::parse(&prefix).expect("header");
        assert_eq!(frame.kind, kind);
        assert_eq!(payload.is_some(), split);
        assert_eq!(
            frame.length.get() as usize,
            prefix.len() - frame.header_len + payload.as_ref().map_or(0, Vec::len)
        );
        if kind == TYPE_PUSH_PROMISE {
            let (id, used) = VarInt::decode(&prefix[frame.header_len..]).expect("push id");
            assert_eq!(id.get(), 64);
            assert!(prefix.len() > frame.header_len + used);
            assert!(matches!(Payload::parse(&prefix, usize::MAX),
                Ok((Payload::PushPromise { push_id, .. }, _)) if push_id.get() == 64));
        }
    }
}

#[test]
fn receive_owners() {
    for (body, split, next) in [
        (b"transport-owned".as_slice(), None, None),
        (b"fragmented-body", Some(3), None),
        (&[b'a'; 300], None, Some([b'b'; 300].as_slice())),
    ] {
        let mut sender = Connection::<_, _, block::Response>::new().expect("client");
        let mut receiver = Connection::<_, _, block::Plan>::new().expect("server");
        UPLOAD
            .try_deliver(&mut sender, &mut receiver)
            .expect("headers");

        let mut wire = if split.is_none() && next.is_none() {
            Send::new(&mut sender)
                .data(Id::ZERO, body, Boundary::More)
                .expect("data");
            sender
                .events()
                .poll_write()
                .expect("output")
                .expect("data")
                .try_bytes()
                .expect("wire")
        } else {
            drop(sender);
            let mut bytes = Vec::with_capacity(if next.is_some() { 640 } else { 128 });
            Payload::encode(TYPE_DATA, body, &mut bytes).expect("data");
            bytes
        };
        let offset = Header::parse(&wire).expect("header").header_len;
        let tail = split.map(|n| wire.split_off(offset + n));
        let mut second = tail
            .as_ref()
            .map(|part| (part.as_ptr(), &body[wire.len() - offset..]));
        if let Some(next) = next {
            let start = wire.len();
            Payload::encode(TYPE_DATA, next, &mut wire).expect("second");
            let head = Header::parse(&wire[start..]).expect("second header");
            second = Some((wire.as_ptr().wrapping_add(start + head.header_len), next));
        }
        let first = wire.as_ptr().wrapping_add(offset);
        Receive::new(&mut receiver)
            .append(Id::ZERO, wire, Boundary::More)
            .expect("first");
        let Some(Event::Data {
            data: Some(held), ..
        }) = next_event(&mut receiver).expect("first")
        else {
            panic!("first");
        };
        let mut parts = (&held).into_iter();
        let bytes = parts.next().expect("payload");
        assert_eq!(bytes.as_ptr(), first);
        assert_eq!(bytes, &body[..split.unwrap_or(body.len())]);
        assert!(parts.next().is_none());

        if let Some(tail) = tail {
            Receive::new(&mut receiver)
                .append(Id::ZERO, tail, Boundary::More)
                .expect("tail");
        }
        if let Some((ptr, expected)) = second {
            let Some(Event::Data {
                data: Some(data), ..
            }) = next_event(&mut receiver).expect("second")
            else {
                panic!("second");
            };
            let mut parts = (&data).into_iter();
            let bytes = parts.next().expect("second payload");
            assert_eq!(bytes.as_ptr(), ptr);
            assert_eq!(bytes, expected);
            assert!(parts.next().is_none());
        }
    }
}

#[test]
fn erased_data_retries() {
    let pool = Pool::try_new(1, 6).expect("one packet");
    let wire = pool
        .try_copy_mut(b"\0\x04body")
        .expect("DATA fits")
        .expect("packet")
        .freeze();
    let payload = wire.as_ref().as_ptr().wrapping_add(2);
    let mut source = Connection::<_, _, block::Plan>::new().expect("request server");
    UPLOAD
        .try_deliver(&mut Connection::new().expect("request sender"), &mut source)
        .expect("headers");
    let wire = Shared::<resident::State<'_>>::from(wire.into_shared());
    Receive::new(&mut source)
        .append(Id::ZERO, wire, Boundary::End)
        .expect("DATA");
    let Some(Event::Data {
        data: Some(input), ..
    }) = next_event(&mut source).expect("event")
    else {
        panic!("expected DATA");
    };
    drop(source);

    let charge = hold::Charge::from_owner(4, 6);
    assert_eq!(*input.write_charge(&mut MaybeUninit::uninit()), charge);
    let mut data = Some(input);

    let Pair {
        mut server,
        mut client,
        mut space,
    } = Pair::try_new().expect("QUIC pair");
    let mut session = Session::<_, block::Response>::with_config(options::Config {
        egress: options::Egress {
            write_capacity: 2,
            ..options::Egress::default()
        },
        ..options::Config::default()
    })
    .expect("one regular write");
    let id = client
        .access(|mut scope| session.egress().open_scope(&mut scope))
        .expect("outbound stream")
        .stream_id();
    session
        .send()
        .headers(id, UPLOAD, Boundary::More)
        .expect("headers");
    assert_eq!(
        session.send().owned(id, &mut data, Boundary::End),
        Err(Error::QueueRegular(Full {
            used: 1,
            added: 1,
            limit: 1,
        }))
    );
    let owner = data.as_ref().expect("unchanged DATA");
    assert_eq!(owner.contiguous().expect("body").as_ptr(), payload);
    assert_eq!(*owner.write_charge(&mut MaybeUninit::uninit()), charge);
    client
        .access(|mut scope| session.egress().settle_scope(&mut scope))
        .expect("flush headers");
    session
        .send()
        .owned(id, &mut data, Boundary::End)
        .expect("retry");
    assert!(data.is_none());
    assert_eq!(session.h3().retained(id).expect("staged"), charge);
    client
        .access(|mut scope| session.egress().settle_scope(&mut scope))
        .expect("handoff");
    assert!(session.h3().retained(id).expect("handed off").is_empty());
    let now = client.view().send_at(Instant::now());
    Pair::try_send(&mut space, &mut client, &mut server, now).expect("request");
    assert_eq!(pool.available(), 0);
    let ack = server.view().send_at(now + Duration::from_millis(30));
    Pair::try_send(&mut space, &mut server, &mut client, ack).expect("ACK");
    assert_eq!(pool.available(), 1);
}
