use dope_quic::stream::send::Buffer;
use sark_h3::conn::push;
use sark_http::field::metadata::block;
use sark_http::literal;

use crate::common::{
    atomic::Setup,
    conn::{next_event, payload::Write as _},
    field::entry,
    message::promise::Authority,
    qpack::Instruction,
    stream::Stream as _,
};

pub mod common;

use std::num::NonZero;

use dope_quic::wire::stream::Id;
use o3::buffer::hold::evidence::On;
use o3::buffer::write::Sink as _;
use o3::depot::{capacity, queue::group};
use o3::mem::slot;
use sark_core::manifold::stream::Boundary;
use sark_h3::{
    conn::{
        Connection, Error,
        event::{Event, Role},
        io::{Receive, Send, replies},
        options,
        options::Config,
        output::Content,
    },
    frame::{Header, STREAM_TYPE_QPACK_ENCODER, TYPE_HEADERS},
};
use std::mem::MaybeUninit;

const NEXT_STREAM: Id = Id::new(4).expect("stream id");

#[test]
fn headers_wait_for_section() {
    let mut conn = Setup::try_dynamic(2, usize::MAX).expect("dynamic QPACK sender");
    conn.control()
        .open(Id::new(7).expect("control stream"))
        .expect("one total slot remains");
    let queued = conn.wire_len();
    for _ in 0..128 {
        assert!(matches!(
            Send::new(&mut conn).headers(
                Id::ZERO,
                [literal!(entry(b"x-failed", b"must-not-survive"))],
                Boundary::More,
            ),
            Err(Error::Egress(group::Error::Entries(capacity::Shortage {
                requested: need,
                available: 1,
            }))) if need == NonZero::<usize>::MIN.saturating_add(1)
        ));
        assert_eq!(conn.wire_len(), queued, "failed batch publishes no bytes");
    }
    let control = conn
        .events()
        .poll_write()
        .expect("write queue")
        .expect("only control prefix queued");
    assert_eq!(control.stream_id().get(), 7);
    assert!(matches!(
        Setup::try_recover(conn, NEXT_STREAM).expect("static recovery").content,
        Content::Wire { prefix, .. } if Header::parse(&prefix).expect("HEADERS prefix").kind == TYPE_HEADERS
    ));
}

#[test]
fn byte_credit_is_atomic() {
    let mut conn = Setup::try_dynamic(8, 8).expect("dynamic QPACK sender");
    assert!(matches!(
        Send::new(&mut conn).headers(
            Id::ZERO,
            [literal!(entry(b"x-over-byte-budget", b"never-committed"))],
            Boundary::More,
        ),
        Err(Error::BudgetWire {
            retained: 0,
            additional,
            limit: 8,
        }) if additional > 8
    ));
    Setup::try_recover(conn, NEXT_STREAM).expect("static recovery");
}

#[test]
fn push_batch_is_atomic() {
    let mut conn = Setup::try_dynamic(2, usize::MAX).expect("dynamic QPACK sender");
    conn.control()
        .open(Id::new(7).expect("control stream"))
        .expect("one total slot remains");
    conn.allow_push(Role::Server, 7).expect("push grant");
    assert!(matches!(
        Send::new(&mut conn).promise(Id::ZERO, 7, [literal!(entry(b"x-push", b"must-not-survive"))]),
        Err(Error::Egress(group::Error::Entries(capacity::Shortage {
            requested: need,
            available: 1,
        }))) if need == NonZero::<usize>::MIN.saturating_add(1)
    ));
    assert!(matches!(
        Send::new(&mut conn).cancel(7),
        Err(Error::Push(push::Error::Unknown { push_id: 7 }))
    ));
    let control = conn
        .events()
        .poll_write()
        .expect("write queue")
        .expect("only control prefix queued");
    assert_eq!(control.stream_id().get(), 7);
    Setup::try_recover(conn, NEXT_STREAM).expect("static recovery");
}

#[test]
fn dynamic_batch_decodes() {
    let mut sender = Setup::try_dynamic(3, usize::MAX).expect("dynamic QPACK sender");
    let body = b"owner".to_vec();
    let pointer = body.as_ptr();
    let mut draft = MaybeUninit::uninit();
    let prepared = sender
        .reply()
        .prepare(
            Id::ZERO,
            [
                literal!(entry(b":status", b"200")),
                literal!(entry(b"x-dynamic", b"committed-owned-prefix")),
            ],
            slot::Vacant::new(&mut draft),
        )
        .map(slot::Occupied::into_inner)
        .expect("fixed atomic QPACK scenario must succeed");
    let body = replies::Data::try_new(Buffer::Owned(body))
        .map_err(|(error, _)| error)
        .expect("fixture body fits one DATA frame");
    let [charge] = prepared
        .commit::<On>(Some(body), Boundary::End)
        .expect("dynamic batch must commit");
    assert_eq!(charge, sender.retained(Id::ZERO).expect("response owners"));

    let [qpack, headers, data] = ["QPACK delta", "HEADERS", "DATA"].map(|kind| {
        sender
            .events()
            .poll_write()
            .expect("write queue")
            .expect(kind)
    });
    let encoder = Id::new(3).expect("encoder stream");
    assert_eq!(qpack.stream_id(), encoder);
    assert_eq!(headers.stream_id(), Id::ZERO);
    assert_eq!(data.stream_id(), Id::ZERO);
    let body = match &data.content {
        Content::Data {
            payload: Some(Buffer::Owned(body)),
            ..
        } => Some(body),
        _ => None,
    }
    .expect("DATA must retain its owned payload");
    assert_eq!(body.as_ptr(), pointer);

    let mut receiver = Connection::<_, _, block::Response>::with_config(Config {
        qpack: options::Qpack {
            decoder: options::Decode {
                table_bytes: 256,
                blocked_streams: 1,
            },
            ..options::Qpack::default()
        },
        ..Config::default()
    })
    .expect("fixed atomic QPACK scenario must succeed");
    Send::new(&mut receiver)
        .headers(Id::ZERO, Authority, Boundary::End)
        .expect("originating request");
    let mut wire = Vec::new();
    wire.write_slice(STREAM_TYPE_QPACK_ENCODER.pack().as_ref())
        .expect("encoder stream prefix");
    Instruction::Capacity(256)
        .try_encode(&mut wire)
        .expect("QPACK fixture");
    wire.extend(qpack.try_bytes().expect("H3 wire bytes"));
    Receive::new(&mut receiver)
        .append(encoder, wire, Boundary::More)
        .expect("fixed atomic QPACK scenario must succeed");
    Receive::new(&mut receiver)
        .append(
            Id::ZERO,
            headers.try_bytes().expect("H3 wire bytes"),
            Boundary::More,
        )
        .expect("fixed atomic QPACK scenario must succeed");
    assert!(
        match next_event(&mut receiver).expect("fixed atomic QPACK scenario must succeed") {
            Some(Event::Headers { head, .. }) => head.into_parts().0.iter().any(|field| {
                field.name == b"x-dynamic" && field.value == b"committed-owned-prefix"
            }),
            _ => false,
        }
    );
}
