use crate::common::{
    hpack::{Fields, GET},
    protocol::{
        Session,
        rules::{Request, Settings},
        session::{Frame, Wire},
    },
};
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    conn::{config, event::Event, machine::Connection},
    stream::Id,
};
use sark_h2::{frame, frame::numbers::ErrorCode};
use sark_http::field::metadata::block::Plan;
use sark_http::field::metadata::{map::record::Entry, section::rules};

#[test]
fn accepts_trailers() {
    let plan = config::Validated::new(config::Config {
        local_settings: config::Settings {
            max_header_list_size: Some(1024),
            ..config::Settings::DEFAULT
        },
        ..config::Config::default()
    })
    .expect("header limits");
    let initial = Fields::new(&GET).try_encode().expect("request");
    let request = Frame::new(1, &initial)
        .try_headers(Boundary::More, frame::Block::End)
        .expect("headers");
    let data = Frame::new(1, b"x").try_data(Boundary::More).expect("data");
    let value = [b'a'; 992];
    for len in [991, 992] {
        let mut conn: Connection<Plan, rules::RetainRaw<26>> =
            plan.open().expect("prefixed header storage");
        Session::new(&mut conn).try_prime().expect("preface");
        let _ = conn.ingress().ingest(&request).expect("request");
        assert!(matches!(
            Session::new(&mut conn).try_event().expect("decode input"),
            Some(Event::Head { .. })
        ));
        let _ = conn.ingress().ingest(&data).expect("data");
        assert!(matches!(
            Session::new(&mut conn).try_event().expect("decode input"),
            Some(Event::Data { .. })
        ));
        conn.consume(usize::MAX);
        let value = &value[..len];
        let fields = Fields::new(&[Entry::new(b"x", value)])
            .try_never()
            .expect("never-indexed literal block");
        Session::new(&mut conn)
            .try_feed(Frame::new(1, &fields).try_headers(Boundary::End, frame::Block::End))
            .expect("trailer admission");
        let event = Session::new(&mut conn).try_event().expect("decode input");
        if len == 991 {
            assert!(matches!(
                event,
                Some(Event::Trailers {
                    head,
                    boundary: Boundary::End,
                    ..
                }) if head.fields().get(b"x") == Some(value)
            ));
            assert_eq!(Wire::new(conn.protocol().output().0).try_reset(), Ok(None));
        } else {
            assert!(matches!(
                event,
                Some(Event::StreamReset {
                    error: ErrorCode::ProtocolError,
                    validation: Some(rejected),
                    ..
                }) if rejected.admit == sark_http::field::metadata::hpack::decode::Admission::Exceeded
            ));
        }
    }
}

#[test]
fn rejects_pseudo_trailer() {
    let initial = Fields::new(&GET).try_encode().expect("request");
    let request = Frame::new(1, &initial)
        .try_headers(Boundary::More, frame::Block::End)
        .expect("headers");
    let data = Frame::new(1, b"x").try_data(Boundary::More).expect("data");
    for field in [
        GET[0],
        Entry::new(b"te", b"trailers"),
        Entry::new(b"content-length", b"0"),
    ] {
        let mut conn = Session::<Plan>::try_connect().expect("server");
        let _ = conn.ingress().ingest(&request).expect("request");
        assert!(matches!(
            Session::new(&mut conn).try_event().expect("request"),
            Some(Event::Head { .. })
        ));
        let _ = conn.ingress().ingest(&data).expect("data");
        assert!(matches!(
            Session::new(&mut conn).try_event().expect("data"),
            Some(Event::Data { .. })
        ));
        conn.consume(usize::MAX);
        let block = Fields::new(&[field]).try_encode().expect("trailer");
        Session::new(&mut conn)
            .assert_feed(Frame::new(1, &block).try_headers(Boundary::End, frame::Block::End));
        assert!(matches!(
            Session::new(&mut conn).try_event().expect("reset"),
            Some(Event::StreamReset {
                stream_id: id, error: ErrorCode::ProtocolError, ..
            }) if id == Id::FIRST_CLIENT
        ));
        Wire::new(conn.protocol().output().0)
            .assert_reset(Id::FIRST_CLIENT, ErrorCode::ProtocolError);
    }
}

#[test]
fn rejects_split_headers() {
    let max = Request::new(&[]).size() - 1;
    for (fields, limit) in [(&GET[1..], None), (&GET[..], Some(max))] {
        let mut conn = match limit {
            None => Session::<Plan>::try_connect(),
            Some(limit) => Settings::limited(limit).try_connect(),
        }
        .expect("server");
        let block = Fields::new(fields).try_encode().expect("block");
        let (start, end) = block.split_at(block.len() / 2);
        Session::new(&mut conn)
            .assert_feed(Frame::new(1, start).try_headers(Boundary::End, frame::Block::More));
        assert!(conn.next_event().is_none());
        Session::new(&mut conn).assert_feed(Frame::new(1, end).try_continue(frame::Block::End));
        assert!(conn.next_event().is_none());
        Wire::new(conn.protocol().output().0)
            .assert_reset(Id::FIRST_CLIENT, ErrorCode::ProtocolError);
        assert!(conn.state().streams().get(Id::FIRST_CLIENT).is_none());
    }
}
