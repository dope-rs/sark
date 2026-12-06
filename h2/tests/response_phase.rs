pub mod common;

use std::num::NonZero;

use common::{
    capacity::Fragments,
    hpack::Fields,
    protocol::{Session, conn::Controls, session::Frame},
};
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    conn::{event::Event, machine::Connection},
    frame::{Ack, Block, numbers::ErrorCode},
    hpack::encode::Encoder,
};
use sark_http::field::metadata::block::Response;
use sark_http::field::metadata::map::record::Entry;

#[test]
fn keeps_initial_phase() {
    for chunk in [NonZero::<usize>::MAX, NonZero::<usize>::MIN] {
        let mut conn = Connection::<Response>::try_new().expect("client");
        Session::new(&mut conn)
            .try_event()
            .expect("decode input")
            .expect("initial preface event");
        Session::new(&mut conn).try_prime().expect("peer preface");
        let stream = Session::new(&mut conn).try_open().expect("request");
        let mut encoder = Encoder::try_new(4096).expect("peer encoder");
        let interim = Fields::new(&[
            Entry::new(b":status", b"103"),
            Entry::new(b"x-phase", b"retained"),
        ])
        .try_with(&mut encoder)
        .expect("informational block");
        for wire in Fragments::new(stream, Boundary::More, &interim)
            .try_split(chunk)
            .expect("informational frames")
        {
            let _ = conn.ingress().ingest(&wire).expect("informational ingress");
        }
        let block = Fields::new(&[
            Entry::new(b":status", b"200"),
            Entry::new(b"content-length", b"4"),
            Entry::new(b"x-phase", b"retained"),
        ])
        .try_with(&mut encoder)
        .expect("final block using the same HPACK table");
        let frames = Fragments::new(stream, Boundary::More, &block)
            .try_split(chunk)
            .expect("final frames");
        for wire in frames {
            let _ = conn.ingress().ingest(&wire).expect("buffer final response");
        }
        assert!(
            matches!(Session::new(&mut conn).try_event().expect("decode input"), Some(Event::Head {
                stream_id,
                ref head,
                boundary: Boundary::More,
            }) if stream_id == stream && head.fields().get(b":status") == Some(b"103".as_slice()))
        );
        assert!(
            matches!(Session::new(&mut conn).try_event().expect("decode input"), Some(Event::Head {
                stream_id,
                ref head,
                boundary: Boundary::More,
            }) if stream_id == stream
                && head.fields().get(b":status") == Some(b"200".as_slice())
                && head.fields().get(b"x-phase") == Some(b"retained".as_slice()))
        );
        let data = Frame::new(stream.into_u32(), b"body")
            .try_data(Boundary::End)
            .expect("final DATA");
        let _ = conn
            .ingress()
            .ingest(&data)
            .expect("DATA follows final response");
        assert!(
            matches!(Session::new(&mut conn).try_event().expect("decode input"), Some(Event::Data {
                ref data,
                boundary: Boundary::End,
                ..
            }) if data.contiguous() == Some(b"body".as_slice()))
        );
        assert!(conn.next_event().is_none());
    }
}

#[test]
fn informational_cannot_end() {
    for chunk in [NonZero::<usize>::MAX, NonZero::<usize>::MIN] {
        let mut conn = Connection::<Response>::try_new().expect("client");
        Session::new(&mut conn).try_prime().expect("peer preface");
        let mut encoder = Encoder::try_new(4096).expect("peer encoder");
        for status in [b"103", b"200"] {
            let stream = Session::new(&mut conn).try_open().expect("request");
            let block = Fields::new(&[
                Entry::new(b":status", status),
                Entry::new(b"x-phase", b"retained"),
            ])
            .try_with(&mut encoder)
            .expect("response block");
            for wire in Fragments::new(stream, Boundary::End, &block)
                .try_split(chunk)
                .expect("response frames")
            {
                let _ = conn.ingress().ingest(&wire).expect("response ingress");
            }
            let event = Session::new(&mut conn)
                .try_event()
                .expect("decode input")
                .expect("response disposition");
            if status == b"103" {
                assert!(matches!(
                    event,
                    Event::StreamReset {
                        stream_id,
                        error: ErrorCode::ProtocolError,
                        validation: None,
                        ..
                    } if stream_id == stream
                ));
            } else {
                assert!(matches!(
                    event,
                    Event::Head {
                        head,
                        boundary: Boundary::End,
                        ..
                    } if head.fields().get(b"x-phase") == Some(b"retained".as_slice())
                ));
            }
            assert!(!conn.status().streams().get(stream).is_some());
        }
    }
}

#[test]
fn data_needs_final() {
    for interim in [false, true] {
        let mut conn = Connection::<Response>::try_new().expect("client");
        Session::new(&mut conn)
            .try_event()
            .expect("decode input")
            .expect("initial preface event");
        Session::new(&mut conn).try_prime().expect("peer preface");
        let stream = Session::new(&mut conn).try_open().expect("request");
        if interim {
            let block = Fields::new(&[Entry::new(b":status", b"103")])
                .try_encode()
                .expect("informational block");
            let wire = Frame::new(stream.into_u32(), &block)
                .try_headers(Boundary::More, Block::End)
                .expect("informational frame");
            let _ = conn.ingress().ingest(&wire).expect("informational ingress");
            Session::new(&mut conn)
                .try_event()
                .expect("decode input")
                .expect("informational event");
        }
        Session::new(&mut conn)
            .try_feed(Controls::new(Ack::Complete).try_ping([7; 8]))
            .expect("occupy the event slot");
        let before = conn.status().flow().recv_window().value();
        let data = Frame::new(stream.into_u32(), b"bad")
            .try_padded(Boundary::End, 2)
            .expect("premature padded DATA");
        let _ = conn.ingress().ingest(&data).expect("buffer deferred DATA");
        assert_eq!(conn.status().flow().recv_window().value(), before);
        assert!(conn.status().streams().get(stream).is_some());
        assert!(matches!(
            Session::new(&mut conn).try_event().expect("decode input"),
            Some(Event::Ping { .. })
        ));
        assert!(
            matches!(Session::new(&mut conn).try_event().expect("decode input"), Some(Event::StreamReset {
            stream_id,
            error: ErrorCode::ProtocolError,
            validation: None,
            ..
        }) if stream_id == stream)
        );
        assert_eq!(conn.status().flow().recv_window().value(), before - 6);
        assert!(!conn.status().streams().get(stream).is_some());
        assert!(conn.next_event().is_none());
    }
}
