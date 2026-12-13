use dope_quic::stream::send::Buffer;
use dope_quic::wire::stream::Id;
use sark_h3::{
    conn::{
        self,
        io::{Send, replies},
        output::{Content, Write},
    },
    frame::{Header, Prefix},
    stream::Target,
};
use sark_http::literal;

use crate::common::{atomic::Setup, field::entry};

pub mod common;

use dope_quic::wire::varint::VarInt;
use o3::buffer::hold::evidence::On;
use o3::mem::slot;
use sark_core::manifold::stream::Boundary;
use sark_h3::frame::{TYPE_DATA, TYPE_HEADERS};
use std::mem::MaybeUninit;

#[test]
fn head_width() {
    let mut fields = [literal!(entry(b"cache-control", b"no-cache")); 62];
    fields[0] = literal!(entry(b":status", b"200"));
    for (len, want) in [(61, &[1, 63, 0, 0][..]), (62, &[1, 64, 64, 0, 0][..])] {
        let mut conn = Setup::with_writes(2).try_build().expect("egress");
        Send::new(&mut conn)
            .headers(Id::ZERO, &fields[..len], Boundary::End)
            .expect("headers");
        let write = frame(conn.events().poll_write(), TYPE_HEADERS);
        assert!(matches!(
            &write.content,
            Content::Wire { prefix, payload: Some(lines) }
                if &**prefix == want && lines.len() == len
        ));
    }
}

#[test]
fn inline_rollback() {
    use o3::{depot::queue::group, mem::credit};

    use crate::common::conn::payload::Write as _;

    for wire in [24u8, 25] {
        let len = wire - 8;
        let value = &[b'a'; 17][..usize::from(len)];
        let fields = [
            literal!(entry(b":status", b"200")),
            entry(b"x", value).expect("literal field"),
        ];
        let mut conn = Setup::try_dynamic(2, usize::MAX).expect("dynamic QPACK sender");
        let control = Id::new(7).expect("control stream");
        conn.control().open(control).expect("one slot left");
        let before = (conn.wire_len(), conn.resident_len());
        assert!(matches!(
            Send::new(&mut conn).headers(Id::ZERO, fields, Boundary::End),
            Err(conn::Error::Egress(group::Error::Entries(credit::Error {
                requested,
                available: 1,
            }))) if requested.get() == 2
        ));
        assert_eq!((conn.wire_len(), conn.resident_len()), before);
        let queued = conn.events().poll_write().expect("queue").expect("control");
        assert_eq!(queued.stream_id(), control);

        let charge = Send::new(&mut conn)
            .headers(Id::ZERO, fields, Boundary::End)
            .expect("retry the same section");
        let encoder = conn.events().poll_write().expect("queue").expect("insert");
        assert_eq!(encoder.stream_id().get(), 3);
        let insert = encoder.try_bytes().expect("insert bytes");
        assert_eq!(&insert[..3], &[0x41, b'x', len]);
        assert_eq!(&insert[3..], value);
        let headers = frame(conn.events().poll_write(), TYPE_HEADERS);
        assert_eq!(headers.charge(), Some(charge));
        assert!(matches!(headers.boundary(), Boundary::End));
        let Content::Wire {
            prefix: Prefix::Inline(prefix),
            payload,
        } = headers.content
        else {
            unreachable!("headers")
        };
        let (head, tail) = prefix.as_ref().split_at(4);
        assert_eq!(head, &[1, wire - 2, 0, 0]);
        let lines = match (wire, payload.as_deref()) {
            (24, None) => tail,
            (25, Some(lines)) if tail.is_empty() => lines,
            _ => unreachable!("spill"),
        };
        assert_eq!(charge.owners, usize::from(wire == 25));
        assert_eq!(&lines[..4], &[0xd9, 0x21, b'x', len]);
        assert_eq!(&lines[4..], value);
        assert_eq!((conn.wire_len(), conn.resident_len()), (0, 0));
    }
}

#[test]
fn empty_finishes_headers() {
    let stream = Id::ZERO;
    let mut conn = Setup::new(2, usize::MAX, usize::MAX)
        .try_build()
        .expect("egress configuration");
    let mut draft = MaybeUninit::uninit();
    let prepared = conn
        .reply()
        .prepare(
            stream,
            [literal!(entry(b":status", b"204"))],
            slot::Vacant::new(&mut draft),
        )
        .map(slot::Occupied::into_inner)
        .expect("empty fixture response head must encode");

    let [charge] = prepared
        .commit::<On>(None, Boundary::End)
        .expect("empty response must commit in one write slot");
    assert!(charge.is_empty());
    assert!(conn.retained(stream).expect("retained charge") == charge);

    let headers = frame(conn.events().poll_write(), TYPE_HEADERS);
    assert!(matches!(headers.boundary(), Boundary::End));
    assert!(conn.events().poll_write().expect("write queue").is_none());
}

#[test]
fn keeps_body_owner() {
    let target = Target::new(Id::ZERO);
    let mut conn = Setup::new(3, usize::MAX, usize::MAX)
        .try_build()
        .expect("egress configuration");
    let body = b"owner-preserved".to_vec();
    let pointer = body.as_ptr();
    let mut draft = MaybeUninit::uninit();
    let prepared = conn
        .reply()
        .prepare(
            target,
            [literal!(entry(b":status", b"200"))],
            slot::Vacant::new(&mut draft),
        )
        .map(slot::Occupied::into_inner)
        .expect("fixture response head must encode");

    let done = replies::Data::try_new(Buffer::Owned(body)).map(|body| (prepared, body));
    assert!(done.is_ok(), "fixture body fits one DATA frame");
    if let Ok((prepared, body)) = done {
        let [charge] = prepared
            .commit::<On>(Some(body), Boundary::End)
            .expect("prepared response commits");
        assert_eq!(charge.logical, b"owner-preserved".len());
        assert_eq!(charge.resident, conn.resident_len());
        assert_eq!(charge.owners, 1);
        assert_eq!(
            conn.retained(target.stream_id()).expect("retained charge"),
            charge
        );

        let headers = frame(conn.events().poll_write(), TYPE_HEADERS);
        assert!(headers.stream_id() == target.stream_id());
        assert!(matches!(headers.boundary(), Boundary::More));
        let data = frame(conn.events().poll_write(), TYPE_DATA);
        assert!(data.stream_id() == target.stream_id());
        let boundary = data.boundary();
        assert!(
            matches!(
                &data.content,
                Content::Data {
                    payload: Some(Buffer::Owned(_)),
                    ..
                }
            ),
            "response retains its owned body"
        );
        if let Content::Data {
            payload: Some(Buffer::Owned(body)),
            ..
        } = data.content
        {
            assert_eq!(body.as_ptr(), pointer);
            assert_eq!(body, b"owner-preserved");
            assert!(matches!(boundary, Boundary::End));
            assert!(conn.events().poll_write().expect("write queue").is_none());
        }
    }
}

fn frame(next: Result<Option<Write<'_>>, conn::Error>, kind: VarInt) -> Write<'_> {
    let write = next.expect("write queue").expect("queued write");
    let actual = match &write.content {
        Content::Wire { prefix, .. } => Header::parse(prefix).expect("valid frame prefix").kind,
        Content::Data { .. } => TYPE_DATA,
    };
    assert!(actual == kind);
    write
}
