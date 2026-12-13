use common::{
    hpack::{self, Fields, bound::Literal},
    protocol::{
        Session,
        rules::{Declared, Request, Settings},
        session::{Frame, Wire},
    },
};
use sark_h2::{
    conn::{Error::Header, event::Event},
    stream::Id,
};
use sark_http::field::metadata::block::Plan;
use sark_http::field::metadata::lower::Error::SinkProgress;
use sark_http::field::metadata::strings::Encoding;
use std::num::NonZero;
pub mod common;
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    conn::{config::Config, machine::Connection},
    frame::{Block, numbers::ErrorCode},
};
use sark_http::field::metadata::map::record::Entry;

#[test]
fn rejects_pseudo_fields() {
    let [method, scheme, path, host] = hpack::GET;
    for fields in [
        &[method, scheme, path, Entry::new(b":foo", b"bar")][..],
        &[method, scheme, host],
    ] {
        let mut conn = Session::<Plan>::try_connect().expect("protocol fixture");
        let block = Fields::new(fields).try_encode().expect("request");
        Session::new(&mut conn)
            .assert_feed(Frame::new(1, &block).try_headers(Boundary::End, Block::End));
        let stream = Id::FIRST_CLIENT;
        assert!(!conn.state().streams().get(stream).is_some());
        assert!(conn.next_event().is_none());
        Wire::new(conn.protocol().output().0).assert_reset(stream, ErrorCode::ProtocolError);
    }
}

#[test]
fn request_field_policy() {
    let valid: &[(&[u8], &[u8])] = &[(b"te", b"trailers,\t, Trailers"), (b"te", b"trailers")];
    let bad_te: &[(&[u8], &[u8])] = &[(b"te", b"gzip")];
    let bad_host: &[(&[u8], &[u8])] = &[(b"host", b"foreign.example")];
    let lengths: &[(&[u8], &[u8])] = &[(b"content-length", b"5"), (b"content-length", b"9")];
    for (extra, accepted) in [
        (&[][..], true),
        (valid, true),
        (bad_te, false),
        (bad_host, false),
        (lengths, false),
    ] {
        let mut conn = Session::<Plan>::try_connect().expect("protocol fixture");
        let block = Request::new(extra).try_encode().expect("protocol fixture");
        Session::new(&mut conn)
            .try_feed(Frame::new(1, &block).try_headers(Boundary::End, Block::End))
            .expect("request ingress");
        let event = Session::new(&mut conn).try_event().expect("decode input");
        let reset = Wire::new(conn.protocol().output().0)
            .try_reset()
            .expect("protocol wire fixture");
        if accepted {
            assert!(matches!(event, Some(Event::Head { .. })), "{extra:?}");
            assert_eq!(reset, None);
        } else {
            assert!(event.is_none(), "{extra:?}");
            assert_eq!(reset, Some((Id::FIRST_CLIENT, ErrorCode::ProtocolError)));
            assert!(!conn.state().streams().get(Id::FIRST_CLIENT).is_some());
        }
    }
}

#[test]
fn retains_declared_fields() {
    let mut conn = Connection::<Plan, Declared>::try_new().expect("declared fields");
    Session::new(&mut conn).try_prime().expect("preface");
    let block = Request::new(&[(b"x-ignored", b"discard-me"), (b"x-name", b"alice")])
        .try_encode()
        .expect("request");
    Session::new(&mut conn)
        .assert_feed(Frame::new(1, &block).try_headers(Boundary::End, Block::End));
    let Some(Event::Head { head, .. }) = Session::new(&mut conn).try_event().expect("decode input")
    else {
        panic!("missing head");
    };
    let (headers, selected, _) = head.into_parts();
    let expected: [&[u8]; 5] = [b"GET", b"http", b"/", b"x", b"alice"];
    assert_eq!(selected, 14);
    assert!(
        headers
            .iter_from(0)
            .expect("headers")
            .map(|field| field.expect("retained field").2)
            .eq(expected)
    );
}

/// Never-indexed x-name bytes exercise the declared tag's direct writer.
#[test]
fn rejects_tagged_value() {
    let mut conn = Connection::<Plan, Declared>::try_new().expect("declared fields");
    Session::new(&mut conn).try_prime().expect("preface");
    let [method, scheme, path, host] = hpack::GET;
    let block = Fields::new(&[method, scheme, path, host, Entry::new(b"x-name", b"\0")])
        .try_never()
        .expect("never-indexed literal block");
    Session::new(&mut conn)
        .try_feed(Frame::new(1, &block).try_headers(Boundary::End, Block::End))
        .expect("malformed request rejected");
    assert!(conn.next_event().is_none());
    Wire::new(conn.protocol().output().0).assert_reset(Id::FIRST_CLIENT, ErrorCode::ProtocolError);
    drop(conn);

    let mut config = Config::default();
    config.local_settings.max_header_list_size = Some(64);
    let mut conn = Connection::<Plan, Declared>::with_config(config).expect("declared limit");
    Session::new(&mut conn).try_prime().expect("preface");
    let mut block = vec![0x04, 58, b'/'];
    block.extend_from_slice(&[b'x'; 57]);
    let first = Frame::new(1, &block[..59])
        .try_headers(Boundary::End, Block::More)
        .expect("partial path");
    let _ = conn.ingress().ingest(&first).expect("full tagged lease");
    assert!(conn.next_event().is_none());
    let last = Frame::new(1, &block[59..])
        .try_continue(Block::End)
        .expect("last path byte");
    assert!(matches!(
        conn.ingress().ingest(&last),
        Err(Header(SinkProgress {
            cause,
            stored: [64, 64],
            remaining: 1,
            input: [1, 0, 0],
        })) if cause.into_parts() == (NonZero::<usize>::MIN, 0)
    ));
    assert!(conn.next_event().is_none());
}

#[test]
fn header_list_limit() {
    let extra = Entry::new(b"x-name", b"retained-after-limit");
    let mut block = Fields::new(&hpack::GET).try_encode().expect("GET");
    for over in [false, true] {
        let max = if over {
            block.extend(
                Literal(extra)
                    .try_encode(true, Encoding::Huffman)
                    .expect("literal"),
            );
            Request::new(&[(extra.name, extra.value)]).size() - 1
        } else {
            Request::new(&[]).size()
        };
        let mut conn: Connection<Plan> =
            Settings::limited(max).try_connect().expect("header limit");
        Session::new(&mut conn)
            .assert_feed(Frame::new(1, &block).try_headers(Boundary::End, Block::End));
        if !over {
            assert!(matches!(
                Session::new(&mut conn).try_event().expect("headers"),
                Some(Event::Head { .. })
            ));
            assert!(
                Wire::new(conn.protocol().output().0)
                    .try_reset()
                    .expect("wire")
                    .is_none()
            );
            continue;
        }
        assert!(conn.next_event().is_none());
        Wire::new(conn.protocol().output().0)
            .assert_reset(Id::FIRST_CLIENT, ErrorCode::ProtocolError);
        assert!(!conn.state().streams().get(Id::FIRST_CLIENT).is_some());
        conn.consume(usize::MAX);
        Session::new(&mut conn).assert_feed(
            Frame::new(3, &[0x82, 0x86, 0x84, 0xbe]).try_headers(Boundary::End, Block::End),
        );
        let Some(Event::Head { head, .. }) =
            Session::new(&mut conn).try_event().expect("decode input")
        else {
            panic!("indexed head");
        };
        assert_eq!(head.into_parts().0.get(extra.name), Some(extra.value));
    }
}
