use crate::common::{
    headers::{self, entry},
    hpack::Fields,
    protocol::{
        Session,
        conn::Control,
        session::{Authority, Frame},
    },
};
use o3::buffer::storage;
use sark_core::manifold::{client::io, stream::Boundary};
use sark_core::{
    http::{
        field::{
            self,
            metadata::{
                block::{Initial, Plan, Response},
                section::rules::{Push, RetainRaw},
            },
        },
        payload::response::status::Code,
    },
    literal,
};
use sark_h2::{
    conn::{
        Error,
        config::Config,
        event::Event,
        machine::{Connection, streams::Writer},
    },
    frame::{
        self,
        layout::Header,
        numbers::{ErrorCode, Limit, Type},
    },
    stream::{self, Id, State},
};
use std::{marker::PhantomData, ops::ControlFlow};

fn assert_headers(wire: &[u8], id: Id) {
    let head = Header::parse(wire).expect("HEADERS");
    assert_eq!((head.kind, head.stream_id), (Type::Headers, id));
}

#[test]
fn reset_removes_stream() {
    let mut conn = Session::try_get(Config::default()).expect("GET");
    Session::new(&mut conn).assert_event();
    let id = Id::FIRST_CLIENT;
    assert!(conn.state().streams().get(id).is_some());
    Session::new(&mut conn).assert_feed(Control::new(1).try_reset(ErrorCode::Cancel));
    assert!(matches!(
        Session::new(&mut conn).try_event(),
        Ok(Some(Event::StreamReset { stream_id, error: ErrorCode::Cancel, .. })) if stream_id == id
    ));
    assert!(conn.state().streams().get(id).is_none());
}

#[test]
fn local_stream_ids() {
    for (fields, ids) in [
        (headers::GET.as_slice(), &[1][..]),
        (&headers::GET[..1], &[1, 3][..]),
    ] {
        let mut conn = Session::<Response, Authority>::try_connect().expect("client");
        for &expected in ids {
            let id = conn.egress().request(fields, Boundary::End).expect("GET");
            assert_eq!(id.into_u32(), expected);
        }
        let id = Id::FIRST_CLIENT;
        assert_headers(conn.protocol().output().0, id);
        assert_eq!(
            conn.state().streams().get(id).expect("first").1.state(),
            State::HalfClosedLocal
        );
    }
}

#[test]
fn response_emits_headers() {
    let mut conn = Session::<Plan>::try_connect().expect("server");
    Frame::try_get(&mut conn).expect("GET");
    conn.egress()
        .respond(
            Id::FIRST_CLIENT,
            field::Response::new(Code::OK, PhantomData::<headers::Text>),
            Boundary::End,
        )
        .expect("response");
    let out = conn.protocol().output().0;
    assert_headers(out, Id::FIRST_CLIENT);
    let expected = Fields::new(&[
        literal!(entry(b":status", b"200")).as_record(),
        headers::TEXT.as_record(),
    ])
    .try_encode()
    .expect("dynamic encoding of the same fields");
    assert_eq!(&out[frame::HEADER_LEN..], expected);
    assert!(conn.state().streams().get(Id::FIRST_CLIENT).is_none());
}

#[test]
fn splits_declared_huffman() {
    let limit = Limit::DEFAULT.into_usize();
    let mut config = Config::default();
    config.hpack_encoder.header_list = limit * 2;
    let mut conn = Session::try_get(config).expect("protocol fixture");
    const PADDING: &[u8] = &[0xff; Limit::DEFAULT.into_usize() - 8];
    let padding = field::Entry::new(
        literal!(field::Lower::try_header(b"cache-control")),
        literal!(field::Value::try_bytes(PADDING)),
    );
    conn.egress()
        .respond(
            Id::FIRST_CLIENT,
            field::Response::new(Code::OK, ([padding], PhantomData::<headers::Text>)),
            Boundary::End,
        )
        .expect("encode the split header");

    let expected = Fields::new(&[
        literal!(entry(b":status", b"200")).as_record(),
        padding.as_record(),
        headers::TEXT.as_record(),
    ])
    .try_encode()
    .expect("encode the same HPACK fields");
    let io::Output::Split {
        prefix_len: 0,
        body,
    } = conn.take_write(&mut []).expect("publish the split header")
    else {
        panic!("retained HPACK block");
    };
    let (first, next) = body
        .contiguous()
        .expect("retained HPACK span")
        .split_at(frame::HEADER_LEN + limit);
    assert!(matches!(
        Header::parse(next),
        Ok(header) if header.kind == Type::Continuation
    ));
    assert_eq!(&first[frame::HEADER_LEN..], &expected[..limit]);
    assert_eq!(&next[frame::HEADER_LEN..], &expected[limit..]);
}

#[test]
fn trailers_emit_final() {
    let mut conn = Session::<Plan>::try_connect().expect("server");
    let key = Frame::try_get(&mut conn).expect("GET");
    conn.egress()
        .respond(
            Id::FIRST_CLIENT,
            [literal!(entry(b":status", b"200"))],
            Boundary::More,
        )
        .expect("protocol scenario precondition");
    conn.consume(usize::MAX);

    let mut payload = storage::Shared::try_copy(&[b'x'; 16_384]).expect("response owner");
    assert!(matches!(
        Writer::try_parts(conn.egress(), key, b"head", &mut payload, 0, Boundary::More),
        Ok(ControlFlow::Continue(bytes)) if bytes == 16_384
    ));
    assert_eq!(payload.len(), 16_384);
    assert!(matches!(
        Writer::try_parts(conn.egress(), key, &[], &mut payload, 16_380, Boundary::More),
        Ok(ControlFlow::Continue(bytes)) if bytes == 4
    ));
    assert!(payload.is_empty());
    for expected in [16_380, 4] {
        let mut prefix = [0; 32];
        let write = conn.take_write(&mut prefix).expect("retained DATA");
        let io::Output::Split {
            prefix_len: used,
            body,
        } = write
        else {
            panic!("expected retained DATA");
        };
        assert!(matches!(Header::parse(&prefix[..used]), Ok(head) if head.kind == Type::Data));
        assert_eq!(body.len().get(), expected);
    }

    conn.egress()
        .trail(Id::FIRST_CLIENT, [literal!(entry(b"grpc-status", b"0"))])
        .expect("protocol scenario precondition");

    assert_headers(conn.protocol().output().0, Id::FIRST_CLIENT);
    assert!(conn.state().streams().get(Id::FIRST_CLIENT).is_none());
}

#[test]
fn trailers_close_request() {
    let mut conn = Session::<Response, Authority>::try_connect().expect("client");
    let id = conn
        .egress()
        .request(
            [
                literal!(entry(b":method", b"POST")),
                headers::GET[1],
                literal!(entry(b":path", b"/svc/method")),
                headers::GET[3],
            ],
            Boundary::More,
        )
        .expect("POST");
    conn.consume(usize::MAX);
    conn.egress()
        .trail(id, [literal!(entry(b"x-client-trailer", b"v"))])
        .expect("trailers");
    assert_headers(conn.protocol().output().0, id);
    assert_eq!(
        conn.state().streams().get(id).expect("request").1.state(),
        State::HalfClosedLocal
    );
}

fn assert_closed<R: Initial, A: Push>(
    conn: &Connection<'_, R, RetainRaw, storage::Shared, A>,
    id: Id,
    boundary: Boundary,
    result: Result<(), Error>,
) {
    let state = State::HalfClosedLocal;
    assert_eq!(
        result,
        Err(Error::Transition(
            id,
            stream::Error::StreamClosed {
                state,
                event: stream::Event::Headers { boundary },
                side: stream::Side::Local,
            }
        ))
    );
    assert!(conn.protocol().output().0.is_empty());
    assert_eq!(
        conn.state().streams().get(id).expect("stream").1.state(),
        state
    );
}

#[test]
fn rejects_closed_headers() {
    let mut client = Session::<Response, Authority>::try_connect().expect("client");
    let id = client
        .egress()
        .request(
            [
                literal!(entry(b":method", b"POST")),
                headers::GET[1],
                headers::GET[2],
            ],
            Boundary::End,
        )
        .expect("POST");
    client.consume(usize::MAX);
    let result = client
        .egress()
        .trail(id, [literal!(entry(b"x-trailer", b"v"))]);
    assert_closed(&client, id, Boundary::End, result);
    drop(client);

    let mut server = Session::try_get(Config::default()).expect("GET");
    Session::new(&mut server).assert_event();
    let id = Id::FIRST_CLIENT;
    server
        .egress()
        .respond(id, [literal!(entry(b":status", b"200"))], Boundary::End)
        .expect("response");
    server.consume(usize::MAX);
    let result = server
        .egress()
        .respond(id, [literal!(entry(b":status", b"204"))], Boundary::More);
    assert_closed(&server, id, Boundary::More, result);
}
