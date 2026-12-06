use common::{
    hpack::Fields,
    protocol::{
        Session,
        rules::Settings,
        session::{Frame, Wire},
    },
};
use sark_h2::conn::event::Event;
pub mod common;
use sark_core::manifold::stream::Boundary;
use sark_h2::frame::{Block, numbers::ErrorCode};
use sark_http::field::metadata::block::Response;
use sark_http::field::metadata::map::record::Entry;

#[test]
fn accepts_status() {
    let mut conn = Session::<Response>::try_connect().expect("protocol fixture");
    let id = Session::new(&mut conn)
        .try_open()
        .expect("protocol fixture");
    let block = Fields::new(&[Entry::new(b":status", b"200")])
        .try_encode()
        .expect("protocol fixture");
    Session::new(&mut conn)
        .try_feed(Frame::new(id.into_u32(), &block).try_headers(Boundary::End, Block::End))
        .expect("response HEADERS frame fits ingress");
    let ev = Session::new(&mut conn)
        .try_event()
        .expect("decode input")
        .expect("Headers event");
    assert!(matches!(ev, Event::Head { .. }));
    assert!(
        Wire::new(conn.protocol().output().0)
            .try_reset()
            .expect("protocol wire fixture")
            .is_none()
    );
}

#[test]
fn rejects_header_limit() {
    let mut conn = Settings::limited(41)
        .try_connect()
        .expect("header limit fixture");
    let id = Session::new(&mut conn)
        .try_open()
        .expect("protocol fixture");
    let block = Fields::new(&[Entry::new(b":status", b"200")])
        .try_encode()
        .expect("protocol fixture");
    Session::new(&mut conn)
        .try_feed(Frame::new(id.into_u32(), &block).try_headers(Boundary::End, Block::End))
        .expect("response HEADERS frame fits ingress");
    assert!(matches!(
        Session::new(&mut conn).try_event().expect("decode input"),
        Some(Event::StreamReset {
            stream_id, error: ErrorCode::ProtocolError, ..
        }) if stream_id == id
    ));
    let rst = Wire::new(conn.protocol().output().0)
        .try_reset()
        .expect("protocol wire fixture")
        .expect("RST_STREAM emitted");
    assert!((rst) == (id, ErrorCode::ProtocolError));
    assert!(!conn.state().streams().get(id).is_some());
}

#[test]
fn rejects_missing_status() {
    for fields in [
        [Entry::new(b"content-type", b"text/plain")].as_slice(),
        [
            Entry::new(b":status", b"200"),
            Entry::new(b"te", b"trailers"),
        ]
        .as_slice(),
    ] {
        let mut conn = Session::<Response>::try_connect().expect("protocol fixture");
        let id = Session::new(&mut conn)
            .try_open()
            .expect("protocol fixture");
        let block = Fields::new(fields).try_encode().expect("protocol fixture");
        Session::new(&mut conn)
            .try_feed(Frame::new(id.into_u32(), &block).try_headers(Boundary::End, Block::End))
            .expect("response HEADERS frame fits ingress");
        assert!(matches!(
            Session::new(&mut conn).try_event().expect("decode input"),
            Some(Event::StreamReset {
                stream_id, error: ErrorCode::ProtocolError, ..
            }) if stream_id == id
        ));
        let rst = Wire::new(conn.protocol().output().0)
            .try_reset()
            .expect("protocol wire fixture")
            .expect("RST_STREAM emitted");
        assert_eq!(rst, (id, ErrorCode::ProtocolError));
    }
}
