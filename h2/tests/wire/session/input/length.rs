use crate::common;
use common::{
    hpack::{Fields, GET},
    protocol::{
        Session,
        length::{
            BODY, CONNECT, CONNECT_RESPONSES, EMPTY_LENGTHS, EMPTY_RESPONSES, FORBIDDEN_LENGTHS,
            LENGTHS,
        },
        preface::Preface,
        session::{Frame, Wire},
    },
};
use sark_core::http::field::metadata::{
    block::{Plan, Response},
    map::record::Entry,
};
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    conn::event::Event,
    frame::{Block, numbers::ErrorCode},
    stream::Id,
};

#[test]
fn counts_unpadded_data() {
    let prefix = Frame::new(1, &BODY[..2])
        .try_padded(Boundary::More, 3)
        .expect("prefix");
    for (length, expected) in LENGTHS {
        let block = Fields::new(&[
            GET[0],
            GET[1],
            GET[2],
            GET[3],
            Entry::new(b"content-length", length),
        ])
        .try_encode()
        .expect("request");
        let request = Frame::new(1, &block)
            .try_headers(Boundary::More, Block::End)
            .expect("headers");
        for end in [Boundary::End, Boundary::More] {
            let mut conn = Preface::try_start().expect("preface");
            let _ = conn
                .ingress()
                .ingest(common::INITIAL_SETTINGS)
                .expect("settings");
            Session::new(&mut conn).assert_event();
            conn.consume(usize::MAX);
            let _ = conn.ingress().ingest(&request).expect("request");
            let _ = conn.ingress().ingest(&prefix).expect("buffered prefix");
            assert!(matches!(
                Session::new(&mut conn).try_event().expect("request"),
                Some(Event::Head { .. })
            ));
            assert!(matches!(
                Session::new(&mut conn).try_event().expect("prefix"),
                Some(Event::Data { data, boundary: Boundary::More, .. }) if data.chunks().flatten().eq(&BODY[..2])
            ));
            Session::new(&mut conn).assert_feed(Frame::new(1, &BODY[2..]).try_padded(end, 2));
            if end == Boundary::More && expected >= BODY.len() as u64 {
                assert!(matches!(
                    Session::new(&mut conn).try_event().expect("suffix"),
                    Some(Event::Data { data, boundary: Boundary::More, .. }) if data.chunks().flatten().eq(&BODY[2..])
                ));
                Session::new(&mut conn)
                    .assert_feed(Frame::new(1, &[]).try_headers(Boundary::End, Block::End));
            }
            let event = Session::new(&mut conn)
                .try_event()
                .expect("end")
                .expect("disposition");
            if expected != BODY.len() as u64 {
                assert!(matches!(
                    event,
                    Event::StreamReset {
                        error: ErrorCode::ProtocolError,
                        ..
                    }
                ));
                Wire::new(conn.protocol().output().0)
                    .assert_reset(Id::FIRST_CLIENT, ErrorCode::ProtocolError);
            } else if end == Boundary::More {
                assert!(matches!(
                    event,
                    Event::Trailers {
                        boundary: Boundary::End,
                        ..
                    }
                ));
            } else {
                assert!(
                    matches!(event,Event::Data { data, boundary: Boundary::End, .. } if data.chunks().flatten().eq(&BODY[2..]))
                );
            }
            assert!(conn.next_event().is_none());
        }
    }
}

#[test]
fn initial_end_is_empty() {
    for (length, empty) in EMPTY_LENGTHS {
        let size = Entry::new(b"content-length", length);
        let mut server = Session::<Plan>::try_connect().expect("server");
        let request = Fields::new(&[GET[0], GET[1], GET[2], GET[3], size])
            .try_encode()
            .expect("request");
        Session::new(&mut server)
            .assert_feed(Frame::new(1, &request).try_headers(Boundary::End, Block::End));
        let mut conn = Session::<Response>::try_connect().expect("client");
        let id = Session::new(&mut conn)
            .try_open()
            .expect("stream")
            .into_u32();
        let block = Fields::new(&[Entry::new(b":status", b"200"), size])
            .try_encode()
            .expect("response");
        Session::new(&mut conn)
            .assert_feed(Frame::new(id, &block).try_headers(Boundary::End, Block::End));
        let request = Session::new(&mut server).try_event().expect("request");
        let response = Session::new(&mut conn).try_event().expect("response");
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
                Some(Event::Head {
                    boundary: Boundary::End,
                    ..
                })
            ));
        } else {
            assert!(request.is_none());
            Wire::new(server.protocol().output().0)
                .assert_reset(Id::FIRST_CLIENT, ErrorCode::ProtocolError);
            assert!(matches!(
                response,
                Some(Event::StreamReset {
                    error: ErrorCode::ProtocolError,
                    ..
                })
            ));
        }
        assert!(server.next_event().is_none());
        assert!(conn.next_event().is_none());
    }
}

#[test]
fn empty_ignores_length() {
    for (request, response) in EMPTY_RESPONSES {
        let block = Fields::new(response).try_encode().expect("headers");
        for body in [None, Some(&[][..]), Some(BODY)] {
            let mut conn = Session::<Response>::try_connect().expect("client");
            let id = conn
                .egress()
                .request(request, Boundary::End)
                .expect("request")
                .into_u32();
            let end = if body.is_some() {
                Boundary::More
            } else {
                Boundary::End
            };
            Session::new(&mut conn)
                .assert_feed(Frame::new(id, &block).try_headers(end, Block::End));
            assert!(matches!(
                Session::new(&mut conn).try_event().expect("response"),
                Some(Event::Head { .. })
            ));
            if let Some(body) = body {
                Session::new(&mut conn)
                    .assert_feed(Frame::new(id, body).try_padded(Boundary::End, 2));
                let event = Session::new(&mut conn).try_event().expect("body");
                if body.is_empty() {
                    assert!(
                        matches!(event,Some(Event::Data { data, boundary: Boundary::End, .. }) if data.is_empty())
                    );
                } else {
                    assert!(matches!(
                        event,
                        Some(Event::StreamReset {
                            error: ErrorCode::ProtocolError,
                            ..
                        })
                    ));
                }
            }
            assert!(conn.next_event().is_none());
        }
    }
}

#[test]
fn rejects_forbidden_length() {
    for (request, status, length) in FORBIDDEN_LENGTHS {
        let mut conn = Session::<Response>::try_connect().expect("peer preface");
        let stream = conn
            .egress()
            .request(request, Boundary::End)
            .expect("request");
        let block = Fields::new(&[
            Entry::new(b":status", status),
            Entry::new(b"content-length", length),
        ])
        .try_encode()
        .expect("response block");
        Session::new(&mut conn)
            .try_feed(Frame::new(stream.into_u32(), &block).try_headers(Boundary::More, Block::End))
            .expect("response ingress");
        assert!(matches!(
            Session::new(&mut conn).try_event().expect("decode input"),
            Some(Event::StreamReset {
                error: ErrorCode::ProtocolError,
                ..
            })
        ));
        assert!(conn.next_event().is_none());
    }
}

#[test]
fn connect_response_length() {
    for (status, length) in CONNECT_RESPONSES {
        let block = Fields::new(&[
            Entry::new(b":status", status),
            Entry::new(b"content-length", length),
        ])
        .try_encode()
        .expect("response");
        let tunnel = status != b"400";
        let ends = &[Boundary::End, Boundary::More];
        let cases = if tunnel { &ends[..] } else { &ends[..1] };
        for &end in cases {
            let mut conn = Session::<Response>::try_connect().expect("client");
            let id = conn
                .egress()
                .request(CONNECT, Boundary::More)
                .expect("CONNECT")
                .into_u32();
            Session::new(&mut conn)
                .assert_feed(Frame::new(id, &block).try_headers(Boundary::More, Block::End));
            assert!(matches!(
                Session::new(&mut conn).try_event().expect("headers"),
                Some(Event::Head { .. })
            ));
            let frame = Frame::new(id, BODY);
            Session::new(&mut conn).assert_feed(if tunnel {
                frame.try_padded(end, 2)
            } else {
                frame.try_data(end)
            });
            let data = Session::new(&mut conn).try_event().expect("body");
            if length == b"3" {
                assert!(matches!(
                    data,
                    Some(Event::StreamReset {
                        error: ErrorCode::ProtocolError,
                        ..
                    })
                ));
            } else {
                assert!(matches!(data,Some(Event::Data { data, boundary, .. })
                    if boundary == end &&  data.chunks().flatten().eq(BODY)));
            }
            if end == Boundary::More {
                Session::new(&mut conn)
                    .assert_feed(Frame::new(id, &[]).try_headers(Boundary::End, Block::End));
                assert!(matches!(
                    Session::new(&mut conn).try_event().expect("trailers"),
                    Some(Event::StreamReset {
                        error: ErrorCode::ProtocolError,
                        ..
                    })
                ));
            }
            assert!(conn.next_event().is_none());
        }
    }
}

#[test]
fn connect_before_response() {
    use common::headers::entry;
    use sark_core::literal;

    let mut client = Session::<Response>::try_connect().expect("client");
    let mut server = Session::<Plan>::try_connect().expect("server");
    let id = client
        .egress()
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
        .ingest(client.protocol().output().0)
        .expect("CONNECT ingress");
    assert!(matches!(
        Session::new(&mut server).try_event().expect("decode input"),
        Some(Event::Head { .. })
    ));
    Session::new(&mut server)
        .try_feed(Frame::new(id.into_u32(), BODY).try_data(Boundary::End))
        .expect("DATA before any response");
    assert!(matches!(
        Session::new(&mut server).try_event().expect("decode input"),
        Some(Event::Data { data, boundary: Boundary::End, .. })
            if data.chunks().flatten().eq(BODY)
    ));
    assert!(server.next_event().is_none());
}
