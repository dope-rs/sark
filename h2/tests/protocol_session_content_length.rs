pub mod common;

use common::{
    hpack::{Fields, GET},
    protocol::{
        Session,
        length::{
            BODY, CONNECT, CONNECT_STATUSES, EMPTY_LENGTHS, EMPTY_RESPONSES, FORBIDDEN_LENGTHS,
            LENGTHS,
        },
        session::{Frame, Wire},
    },
};
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    ClientRole, ServerRole,
    conn::{event::Event, machine::Connection},
    frame::{Block, numbers::ErrorCode},
    stream::Id,
};
use sark_http::{field::metadata::map::record::Entry, preface::CLIENT_PREFACE};

#[test]
fn counts_unpadded_data() {
    for (length, expected) in LENGTHS {
        for trailers in [false, true] {
            let mut conn = Connection::<ServerRole>::try_new().expect("server");
            let _ = conn.ingress().ingest(CLIENT_PREFACE).expect("peer preface");
            Session::new(&mut conn)
                .try_event()
                .expect("decode input")
                .expect("preface event");
            let _ = conn
                .ingress()
                .ingest(common::INITIAL_SETTINGS)
                .expect("peer settings");
            Session::new(&mut conn)
                .try_event()
                .expect("decode input")
                .expect("settings event");
            conn.transfer().drain(usize::MAX);
            let block = Fields::new(&[
                GET[0],
                GET[1],
                GET[2],
                GET[3],
                Entry::new(b"content-length", length),
            ])
            .try_encode()
            .expect("request block");
            let _ = conn
                .ingress()
                .ingest(
                    &Frame::new(1, &block)
                        .try_headers(Boundary::More, Block::End)
                        .expect("request headers"),
                )
                .expect("request ingress");
            let prefix = Frame::new(1, &BODY[..2])
                .try_padded(Boundary::More, 3)
                .expect("padded prefix");
            let _ = conn.ingress().ingest(&prefix).expect("buffered prefix");
            assert!(matches!(
                Session::new(&mut conn).try_event().expect("decode input"),
                Some(Event::Head { .. })
            ));
            assert!(
                matches!(Session::new(&mut conn).try_event().expect("decode input"), Some(Event::Data { ref data, boundary: Boundary::More, .. }
                   ) if data.contiguous() == Some(&BODY[..2]))
            );
            let boundary = if trailers {
                Boundary::More
            } else {
                Boundary::End
            };
            let _ = conn
                .ingress()
                .ingest(
                    &Frame::new(1, &BODY[2..])
                        .try_padded(boundary, 2)
                        .expect("padded suffix"),
                )
                .expect("suffix ingress");
            if trailers && expected >= BODY.len() as u64 {
                assert!(
                    matches!(Session::new(&mut conn).try_event().expect("decode input"), Some(Event::Data { ref data, boundary: Boundary::More, .. }
                       ) if data.contiguous() == Some(&BODY[2..]))
                );
                let _ = conn
                    .ingress()
                    .ingest(
                        &Frame::new(1, &[])
                            .try_headers(Boundary::End, Block::End)
                            .expect("trailer frame"),
                    )
                    .expect("trailer ingress");
            }
            let event = Session::new(&mut conn)
                .try_event()
                .expect("decode input")
                .expect("body disposition");
            if expected != BODY.len() as u64 {
                assert!(matches!(
                    event,
                    Event::StreamReset {
                        error: ErrorCode::ProtocolError,
                        ..
                    }
                ));
                assert!(matches!(
                    Wire::new(conn.output().0).try_reset().expect("reset frame"),
                    Some((_, ErrorCode::ProtocolError))
                ));
            } else if trailers {
                assert!(matches!(
                    event,
                    Event::Trailers {
                        boundary: Boundary::End,
                        ..
                    }
                ));
            } else {
                assert!(matches!(
                    event,
                    Event::Data { ref data, boundary: Boundary::End, .. }
                        if data.contiguous() == Some(&BODY[2..])
                ));
            }
            assert!(conn.next().is_none());
        }
    }
}

#[test]
fn initial_end_is_empty() {
    for (length, empty) in EMPTY_LENGTHS {
        let mut server = Session::<ServerRole>::try_connect().expect("client preface");
        let request = Fields::new(&[
            GET[0],
            GET[1],
            GET[2],
            GET[3],
            Entry::new(b"content-length", length),
        ])
        .try_encode()
        .expect("request block");
        let _ = server
            .ingress()
            .ingest(
                &Frame::new(1, &request)
                    .try_headers(Boundary::End, Block::End)
                    .expect("request headers"),
            )
            .expect("request ingress");
        let mut conn = Session::<ClientRole>::try_connect().expect("peer preface");
        let stream = Session::new(&mut conn).try_open().expect("request");
        let block = Fields::new(&[
            Entry::new(b":status", b"200"),
            Entry::new(b"content-length", length),
        ])
        .try_encode()
        .expect("response block");
        let _ = conn
            .ingress()
            .ingest(
                &Frame::new(stream.into_u32(), &block)
                    .try_headers(Boundary::End, Block::End)
                    .expect("response headers"),
            )
            .expect("response ingress");
        let request = Session::new(&mut server).try_event().expect("decode input");
        let response = Session::new(&mut conn)
            .try_event()
            .expect("decode input")
            .expect("response disposition");
        if empty {
            assert!(matches!(
                request,
                Some(Event::Head {
                    boundary: Boundary::End,
                    ..
                })
            ));
            assert!(matches!(
                response,
                Event::Head {
                    boundary: Boundary::End,
                    ..
                }
            ));
        } else {
            assert!(request.is_none());
            assert_eq!(
                Wire::new(server.output().0)
                    .try_reset()
                    .expect("request reset"),
                Some((Id::FIRST_CLIENT, ErrorCode::ProtocolError)),
            );
            assert!(matches!(
                response,
                Event::StreamReset {
                    error: ErrorCode::ProtocolError,
                    ..
                }
            ));
        }
        assert!(server.next().is_none());
        assert!(conn.next().is_none());
    }
}

#[test]
fn empty_ignores_length() {
    for (request, response) in EMPTY_RESPONSES {
        for body in [None, Some(&[][..]), Some(BODY)] {
            let mut conn = Session::<ClientRole>::try_connect().expect("peer preface");
            let stream = conn
                .streams()
                .headers()
                .request(request, Boundary::End)
                .expect("request");
            let block = Fields::new(response).try_encode().expect("response block");
            let _ = conn
                .ingress()
                .ingest(
                    &Frame::new(stream.into_u32(), &block)
                        .try_headers(
                            if body.is_some() {
                                Boundary::More
                            } else {
                                Boundary::End
                            },
                            Block::End,
                        )
                        .expect("response headers"),
                )
                .expect("response ingress");
            assert!(matches!(
                Session::new(&mut conn).try_event().expect("decode input"),
                Some(Event::Head { .. })
            ));
            if let Some(body) = body {
                let _ = conn
                    .ingress()
                    .ingest(
                        &Frame::new(stream.into_u32(), body)
                            .try_padded(Boundary::End, 2)
                            .expect("terminal DATA"),
                    )
                    .expect("DATA ingress");
                let event = Session::new(&mut conn)
                    .try_event()
                    .expect("decode input")
                    .expect("body disposition");
                if body.is_empty() {
                    assert!(matches!(
                        event,
                        Event::Data { data, boundary: Boundary::End, .. }
                            if data.is_empty()
                    ));
                } else {
                    assert!(matches!(
                        event,
                        Event::StreamReset {
                            error: ErrorCode::ProtocolError,
                            ..
                        }
                    ));
                }
            }
            assert!(conn.next().is_none());
        }
    }
}

#[test]
fn rejects_forbidden_length() {
    for (request, status, length) in FORBIDDEN_LENGTHS {
        let mut conn = Session::<ClientRole>::try_connect().expect("peer preface");
        let stream = conn
            .streams()
            .headers()
            .request(request, Boundary::End)
            .expect("request");
        let block = Fields::new(&[
            Entry::new(b":status", status),
            Entry::new(b"content-length", length),
        ])
        .try_encode()
        .expect("response block");
        let _ = conn
            .ingress()
            .ingest(
                &Frame::new(stream.into_u32(), &block)
                    .try_headers(Boundary::More, Block::End)
                    .expect("response headers"),
            )
            .expect("response ingress");
        assert!(matches!(
            Session::new(&mut conn).try_event().expect("decode input"),
            Some(Event::StreamReset {
                error: ErrorCode::ProtocolError,
                ..
            })
        ));
        assert!(conn.next().is_none());
    }
}

#[test]
fn connect_retains_tunnel() {
    for status in CONNECT_STATUSES {
        for trailers in [false, true] {
            let mut conn = Session::<ClientRole>::try_connect().expect("peer preface");
            let stream = conn
                .streams()
                .headers()
                .request(CONNECT, Boundary::More)
                .expect("CONNECT request");
            let block = Fields::new(&[
                Entry::new(b":status", status),
                Entry::new(b"content-length", b"42"),
            ])
            .try_encode()
            .expect("response block");
            let _ = conn
                .ingress()
                .ingest(
                    &Frame::new(stream.into_u32(), &block)
                        .try_headers(Boundary::More, Block::End)
                        .expect("successful CONNECT"),
                )
                .expect("response ingress");
            assert!(matches!(
                Session::new(&mut conn).try_event().expect("decode input"),
                Some(Event::Head { .. })
            ));
            let boundary = if trailers {
                Boundary::More
            } else {
                Boundary::End
            };
            let _ = conn
                .ingress()
                .ingest(
                    &Frame::new(stream.into_u32(), BODY)
                        .try_padded(boundary, 2)
                        .expect("tunnel DATA"),
                )
                .expect("tunnel ingress");
            assert!(matches!(
                Session::new(&mut conn).try_event().expect("decode input"),
                Some(Event::Data { data, boundary: actual, .. })
                    if actual == boundary && data.contiguous() == Some(BODY)
            ));
            if trailers {
                let _ = conn
                    .ingress()
                    .ingest(
                        &Frame::new(stream.into_u32(), &[])
                            .try_headers(Boundary::End, Block::End)
                            .expect("tunnel trailers"),
                    )
                    .expect("trailer ingress");
                assert!(matches!(
                    Session::new(&mut conn).try_event().expect("decode input"),
                    Some(Event::StreamReset {
                        error: ErrorCode::ProtocolError,
                        ..
                    })
                ));
            }
            assert!(conn.next().is_none());
        }
    }
}

#[test]
fn connect_before_response() {
    use common::headers::entry;
    use sark_http::field::literal;

    let mut client = Connection::<ClientRole>::try_new().expect("client");
    let mut server = Connection::<ServerRole>::try_new().expect("server");
    Session::new(&mut client)
        .try_prime()
        .expect("server preface");
    Session::new(&mut server)
        .try_prime()
        .expect("client preface");
    let id = client
        .streams()
        .headers()
        .request(
            [
                CONNECT[0],
                CONNECT[1],
                literal!(entry(b"content-length", b"0")),
            ],
            Boundary::More,
        )
        .expect("CONNECT request");
    let _ = server
        .ingress()
        .ingest(client.output().0)
        .expect("CONNECT ingress");
    assert!(matches!(
        Session::new(&mut server).try_event().expect("decode input"),
        Some(Event::Head { .. })
    ));
    let _ = server
        .ingress()
        .ingest(
            &Frame::new(id.into_u32(), BODY)
                .try_data(Boundary::End)
                .expect("tunnel DATA"),
        )
        .expect("DATA before any response");
    assert!(matches!(
        Session::new(&mut server).try_event().expect("decode input"),
        Some(Event::Data { data, boundary: Boundary::End, .. })
            if data.contiguous() == Some(BODY)
    ));
    assert!(server.next().is_none());
}

#[test]
fn failed_connect_length() {
    for length in [b"3".as_slice(), b"4".as_slice()] {
        let mut conn = Session::<ClientRole>::try_connect().expect("peer preface");
        let stream = conn
            .streams()
            .headers()
            .request(CONNECT, Boundary::More)
            .expect("CONNECT request");
        let block = Fields::new(&[
            Entry::new(b":status", b"400"),
            Entry::new(b"content-length", length),
        ])
        .try_encode()
        .expect("failure response");
        let _ = conn
            .ingress()
            .ingest(
                &Frame::new(stream.into_u32(), &block)
                    .try_headers(Boundary::More, Block::End)
                    .expect("response HEADERS"),
            )
            .expect("response ingress");
        assert!(matches!(
            Session::new(&mut conn).try_event().expect("decode input"),
            Some(Event::Head { .. })
        ));
        let _ = conn
            .ingress()
            .ingest(
                &Frame::new(stream.into_u32(), BODY)
                    .try_data(Boundary::End)
                    .expect("response DATA"),
            )
            .expect("response body ingress");
        let event = Session::new(&mut conn)
            .try_event()
            .expect("decode input")
            .expect("response body disposition");
        if length == b"4" {
            assert!(
                matches!(event, Event::Data { data, boundary: Boundary::End, .. } if data.contiguous() == Some(BODY))
            );
        } else {
            assert!(matches!(
                event,
                Event::StreamReset {
                    error: ErrorCode::ProtocolError,
                    ..
                }
            ));
        }
        assert!(conn.next().is_none());
    }
}
