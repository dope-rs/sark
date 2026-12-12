use dope_quic::stream::send::Buffer;
use dope_quic::wire::stream::Id;
use sark_h3::{
    conn::{
        self,
        io::replies,
        output::{Content, Write},
    },
    frame::Header,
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
        assert_eq!(charge.logical_bytes, b"owner-preserved".len());
        assert_eq!(charge.resident_bytes, conn.resident_len());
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
