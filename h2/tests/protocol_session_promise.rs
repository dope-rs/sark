use common::{
    headers::{self, entry},
    hpack::{Fields, GET},
    protocol::{
        Session,
        conn::{Control, Controls},
        session::{Authority, Frame, OK_RESPONSE, Wire},
    },
};
use o3::buffer::storage::Shared;
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    Endpoint,
    conn::{Association, Error, Protocol, config::Config, event::Event, machine::Connection},
    frame::{Ack, Block, numbers::ErrorCode},
    stream::{Id, State},
};
use sark_http::{
    field::metadata::{block::Response, map::record::Entry, section::rules},
    literal,
};

pub mod common;

type Client<'d> = Connection<'d, Response, rules::RetainRaw, Shared, Authority>;

const REUSED: Error = Error::Protocol(Protocol::Peer {
    actual: Id::FIRST_SERVER,
    last: Id::FIRST_SERVER,
    endpoint: Endpoint::Client,
});

fn assert_promise(conn: &mut Client<'_>) {
    assert!(matches!(
        Session::new(conn).try_event().expect("promise"),
        Some(Event::PushPromise { stream_id, promised_stream_id, .. })
            if stream_id == Id::FIRST_CLIENT && promised_stream_id == Id::FIRST_SERVER
    ));
}

#[test]
fn promise_registration() {
    let mut asset = GET;
    asset[2] = Entry::new(b":path", b"/a");
    let asset = Fields::new(&asset).try_encode().expect("asset");
    let get = Fields::new(&GET).try_encode().expect("GET");
    for (request, boundary, block) in [
        (&headers::GET[..], Boundary::End, &asset),
        (&headers::GET[..1], Boundary::End, &get),
        (&headers::GET[..1], Boundary::More, &get),
    ] {
        let mut conn = Session::<Response, Authority>::try_connect().expect("client");
        let id = conn.egress().request(request, boundary).expect("request");
        conn.consume(usize::MAX);
        if boundary == Boundary::More {
            assert_eq!(
                conn.state()
                    .streams()
                    .get(id)
                    .map(|(_, stream)| stream.state()),
                Some(State::Open)
            );
        }
        let push = Frame::new(id.into_u32(), block)
            .try_push(2, Block::End)
            .expect("push");
        let _ = conn.ingress().ingest(&push).expect("promise");
        assert_promise(&mut conn);
        let (key, stream) = conn
            .state()
            .streams()
            .get(Id::FIRST_SERVER)
            .expect("reserved");
        assert_eq!(stream.state(), State::ReservedRemote);
        if boundary == Boundary::More {
            conn.egress()
                .try_cancel(key, ErrorCode::Cancel)
                .expect("cancel");
            conn.consume(usize::MAX);
            assert_eq!(conn.ingress().ingest(&push), Err(REUSED));
        } else if request.len() == headers::GET.len() {
            assert_eq!(
                conn.ingress()
                    .ingest(&Control::new(2).try_window(1).expect("window")),
                Err(Error::Protocol(Protocol::WindowUpdate {
                    stream: Id::FIRST_SERVER,
                    state: State::ReservedRemote,
                }))
            );
        }
    }
}

#[test]
fn rejects_early_followup() {
    let mut conn = Session::<Response, Authority>::try_connect().expect("client");
    let block = Fields::new(&GET).try_encode().expect("GET");
    let push = Frame::new(1, &block[..1])
        .try_push(2, Block::More)
        .expect("partial push");
    assert_eq!(
        conn.ingress().ingest(&push),
        Err(Error::Protocol(Protocol::Association(Association::Idle(
            Id::FIRST_CLIENT
        ))))
    );
    assert!(conn.state().streams().get(Id::FIRST_SERVER).is_none());
    assert!(conn.next_event().is_none());
}

#[test]
fn rejects_nested_push() {
    let mut conn = Session::<Response, Authority>::try_connect().expect("client");
    Session::new(&mut conn).try_start().expect("request");
    let block = Fields::new(&GET).try_encode().expect("GET");
    Session::new(&mut conn).assert_feed(Frame::new(1, &block).try_push(2, Block::End));
    assert_promise(&mut conn);
    Session::new(&mut conn)
        .assert_feed(Frame::new(2, OK_RESPONSE).try_headers(Boundary::More, Block::End));
    Session::new(&mut conn).assert_event();
    assert_eq!(
        conn.state()
            .streams()
            .get(Id::FIRST_SERVER)
            .map(|(_, stream)| stream.state()),
        Some(State::HalfClosedLocal)
    );
    let nested = Frame::new(2, &block)
        .try_push(4, Block::End)
        .expect("nested");
    assert_eq!(
        conn.ingress().ingest(&nested),
        Err(Error::Protocol(Protocol::Association(Association::Peer(
            Id::FIRST_SERVER
        ))))
    );
    assert!(
        conn.state()
            .streams()
            .get(Id::new(4).expect("id"))
            .is_none()
    );
}

#[test]
fn push_after_response() {
    let block = Fields::new(&GET).try_encode().expect("GET");
    let push = Frame::new(1, &block)
        .try_push(2, Block::End)
        .expect("promise");
    for (request, boundary, state) in [
        (&headers::GET[..1], Boundary::More, State::HalfClosedRemote),
        (&headers::GET[..1], Boundary::End, State::Closed),
        (&headers::GET[..], Boundary::End, State::Closed),
    ] {
        let mut conn = Session::<Response, Authority>::try_connect().expect("client");
        let id = conn.egress().request(request, boundary).expect("request");
        conn.consume(usize::MAX);
        Session::new(&mut conn)
            .assert_feed(Frame::new(1, OK_RESPONSE).try_headers(Boundary::End, Block::End));
        Session::new(&mut conn).assert_event();
        assert_eq!(
            conn.state()
                .streams()
                .get(id)
                .map(|(_, stream)| stream.state()),
            (state != State::Closed).then_some(state)
        );
        let error = conn.ingress().ingest(&push).err().expect("closed parent");
        assert_eq!(error.code(), ErrorCode::ProtocolError);
        assert_eq!(
            error,
            Error::Protocol(Protocol::Association(Association::State {
                stream: id,
                state
            }))
        );
        assert!(conn.state().streams().get(Id::FIRST_SERVER).is_none());
        assert!(conn.next_event().is_none());
    }
}

#[test]
fn push_after_resets() {
    let mut conn = Session::<Response, Authority>::try_connect().expect("client");
    for _ in 0..257 {
        let id = conn
            .egress()
            .request([headers::GET[0]], Boundary::More)
            .expect("request");
        let (key, _) = conn.state().streams().get(id).expect("active");
        conn.egress()
            .try_cancel(key, ErrorCode::Cancel)
            .expect("cancel");
        conn.consume(usize::MAX);
    }
    assert_eq!(conn.state().streams().active_len(), 0);
    let block = Fields::new(&GET).try_encode().expect("GET");
    let push = Frame::new(1, &block).try_push(2, Block::End).expect("push");
    assert_eq!(
        conn.ingress().ingest(&push),
        Err(Error::Protocol(Protocol::Association(Association::State {
            stream: Id::FIRST_CLIENT,
            state: State::Closed,
        })))
    );
    assert!(conn.next_event().is_none());
    assert!(conn.state().streams().get(Id::FIRST_SERVER).is_none());
}

#[test]
fn rejects_reused_promise() {
    let mut conn = Session::<Response, Authority>::try_connect().expect("client");
    Session::new(&mut conn).try_start().expect("request");
    let invalid = Fields::new(&[GET[1], Entry::new(b":path", b"/missing-method"), GET[3]])
        .try_encode()
        .expect("missing method");
    Session::new(&mut conn).assert_feed(Frame::new(1, &invalid).try_push(2, Block::End));
    assert!(conn.next_event().is_none());
    Wire::new(conn.protocol().output().0).assert_reset(Id::FIRST_SERVER, ErrorCode::ProtocolError);
    conn.consume(usize::MAX);
    let block = Fields::new(&GET).try_encode().expect("GET");
    let push = Frame::new(1, &block)
        .try_push(2, Block::End)
        .expect("retry");
    assert_eq!(conn.ingress().ingest(&push), Err(REUSED));
    assert!(conn.state().streams().get(Id::FIRST_SERVER).is_none());
    assert!(conn.next_event().is_none());
}

#[test]
fn refused_push_drains_head() {
    let mut conn = Client::with_config(Config {
        stream_capacity: 1,
        ..Config::default()
    })
    .expect("one slot");
    Session::new(&mut conn).try_prime().expect("preface");
    Session::new(&mut conn).try_start().expect("request");
    let block = Fields::new(&GET).try_encode().expect("GET");
    Session::new(&mut conn).assert_feed(Frame::new(1, &block).try_push(2, Block::End));
    Wire::new(conn.protocol().output().0).assert_reset(Id::FIRST_SERVER, ErrorCode::RefusedStream);
    conn.consume(usize::MAX);
    Session::new(&mut conn)
        .assert_feed(Frame::new(2, OK_RESPONSE).try_headers(Boundary::More, Block::End));
    assert!(conn.next_event().is_none());
    Wire::new(conn.protocol().output().0).assert_reset(Id::FIRST_SERVER, ErrorCode::StreamClosed);
}

#[test]
fn rejects_push_on_tunnel() {
    let block = Fields::new(&GET).try_encode().expect("GET");
    for status in [None, Some(b"200"), Some(b"403")] {
        let response = status.map(|code| {
            Fields::new(&[Entry::new(b":status", code)])
                .try_encode()
                .expect("response")
        });
        for (split, chain) in [(block.len(), Block::End), (block.len() / 2, Block::More)] {
            let mut conn = Session::<Response, Authority>::try_connect().expect("client");
            let id = conn
                .egress()
                .request(
                    [
                        literal!(entry(b":method", b"CONNECT")),
                        literal!(entry(b":authority", b"localhost:443")),
                    ],
                    Boundary::More,
                )
                .expect("CONNECT request");
            conn.consume(usize::MAX);
            if let Some(bytes) = &response {
                Session::new(&mut conn).assert_feed(
                    Frame::new(id.into_u32(), bytes).try_headers(Boundary::More, Block::End),
                );
                assert!(matches!(
                    Session::new(&mut conn).try_event().expect("response"),
                    Some(Event::Head { .. })
                ));
            }
            let push = Frame::new(id.into_u32(), &block[..split])
                .try_push(2, chain)
                .expect("push");
            let result = conn.ingress().ingest(&push);
            if status == Some(b"200") {
                assert_eq!(
                    result,
                    Err(Error::Protocol(Protocol::Association(Association::Tunnel(
                        id
                    ))))
                );
                continue;
            }
            let _ = result.expect("unconnected stream accepts push");
            if split < block.len() {
                Session::new(&mut conn).assert_feed(
                    Frame::new(id.into_u32(), &block[split..]).try_continue(Block::End),
                );
            }
            assert_promise(&mut conn);
        }
    }
}

#[test]
fn push_resumes_event() {
    let mut conn = Session::<Response, Authority>::try_connect().expect("client");
    Session::new(&mut conn).try_start().expect("request");
    let mut fields = GET;
    fields[2] = Entry::new(b":path", b"/promised");
    let block = Fields::new(&fields).try_encode().expect("promised request");
    let split = block.len() / 2;
    let mut wire = Controls::new(Ack::Required)
        .try_ping([1; 8])
        .expect("first ping");
    wire.extend(
        Controls::new(Ack::Required)
            .try_ping([2; 8])
            .expect("second ping"),
    );
    wire.extend(
        Frame::new(1, &block[..split])
            .try_push(2, Block::More)
            .expect("push"),
    );
    wire.extend(
        Frame::new(1, &block[split..])
            .try_continue(Block::End)
            .expect("continuation"),
    );
    let _ = conn
        .ingress()
        .ingest(&wire)
        .expect("buffer ping and promise");
    for value in [1, 2] {
        assert!(matches!(
            Session::new(&mut conn).try_event().expect("ping"),
            Some(Event::Ping { opaque, .. }) if opaque == [value; 8]
        ));
    }
    assert_promise(&mut conn);
}

#[test]
fn push_content_length() {
    for (method, path, length) in [
        (GET[0], b"/content".as_slice(), b"1"),
        (Entry::new(b":method", b"HEAD"), b"/metadata", b"0"),
    ] {
        let mut conn = Session::<Response, Authority>::try_connect().expect("client");
        Session::new(&mut conn).try_start().expect("request");
        let block = Fields::new(&[
            method,
            GET[1],
            Entry::new(b":path", path),
            GET[3],
            Entry::new(b"content-length", length),
        ])
        .try_encode()
        .expect("promised request");
        if length == b"1" {
            let split = block.len() / 2;
            Session::new(&mut conn)
                .assert_feed(Frame::new(1, &block[..split]).try_push(2, Block::More));
            assert!(conn.next_event().is_none());
            Session::new(&mut conn)
                .assert_feed(Frame::new(1, &block[split..]).try_continue(Block::End));
            assert!(conn.next_event().is_none());
            Wire::new(conn.protocol().output().0)
                .assert_reset(Id::FIRST_SERVER, ErrorCode::ProtocolError);
            assert!(conn.state().streams().get(Id::FIRST_SERVER).is_none());
            continue;
        }
        Session::new(&mut conn).assert_feed(Frame::new(1, &block).try_push(2, Block::End));
        assert_promise(&mut conn);
        assert_eq!(
            conn.state()
                .streams()
                .get(Id::FIRST_SERVER)
                .map(|(_, stream)| stream.state()),
            Some(State::ReservedRemote)
        );
        let response = Fields::new(&[
            Entry::new(b":status", b"200"),
            Entry::new(b"content-length", b"42"),
        ])
        .try_encode()
        .expect("HEAD response");
        Session::new(&mut conn)
            .assert_feed(Frame::new(2, &response).try_headers(Boundary::End, Block::End));
        assert!(matches!(
            Session::new(&mut conn).try_event().expect("HEAD response"),
            Some(Event::Head { stream_id, boundary: Boundary::End, .. })
                if stream_id == Id::FIRST_SERVER
        ));
    }
}

#[test]
fn post_goaway_refuses_push() {
    let block = Fields::new(&GET).try_encode().expect("GET");
    let push = Frame::new(1, &block).try_push(2, Block::End).expect("push");
    for split in [0, block.len() / 2] {
        let mut conn = Session::<Response, Authority>::try_connect().expect("client");
        Session::new(&mut conn).try_start().expect("request");
        if split != 0 {
            Session::new(&mut conn)
                .assert_feed(Frame::new(1, &block[..split]).try_push(2, Block::More));
        }
        conn.goaway(ErrorCode::NoError);
        conn.consume(usize::MAX);
        if split == 0 {
            let _ = conn.ingress().ingest(&push).expect("refused promise");
        } else {
            Session::new(&mut conn)
                .assert_feed(Frame::new(1, &block[split..]).try_continue(Block::End));
        }
        assert!(conn.state().streams().get(Id::FIRST_SERVER).is_none());
        assert!(conn.next_event().is_none());
        Wire::new(conn.protocol().output().0)
            .assert_reset(Id::FIRST_SERVER, ErrorCode::RefusedStream);
        conn.consume(usize::MAX);
        assert_eq!(conn.ingress().ingest(&push), Err(REUSED));
        assert!(conn.next_event().is_none());
    }
}
