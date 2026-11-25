pub mod common;

use std::{cell::Cell, pin::Pin};

use common::{
    INITIAL_SETTINGS,
    headers::{GET, TEXT},
    hpack::{Encoded, Fields},
    protocol::session::Frame,
    response::{self, CONNECT, HEAD, Kind, Reply},
};
use o3::{base::cell::region, buffer::resident};
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    ClientRole,
    conn::{CLIENT_PREFACE, machine::Connection},
    frame::{Block, layout::Header, numbers::{ErrorCode, Flags}, payload::Payload},
    hpack::decode::Decoder,
    server::{service::Route, sync::{Conn, Endpoint}},
    stream::Id,
};
use sark_http::payload::response::status::Code;

#[test]
fn suppress_content() {
    for (head, status, kind) in [
        (true, Code::OK, Kind::Fixed),
        (true, Code::RESET_CONTENT, Kind::Sized),
        (false, Code::NO_CONTENT, Kind::Fixed),
        (false, Code::NOT_MODIFIED, Kind::Fixed),
        (false, Code::RESET_CONTENT, Kind::Fixed),
        (false, Code::OK, Kind::EmptyStream),
    ] {
        let mut domain = resident::Domain::new();
        region::Token::scope_pinned(Pin::new(&mut domain), |token, domain| {
            let calls = Cell::new(0);
            let encoded = Cell::new(0);
            let dropped = Cell::new(0);
            let allocations = Cell::new(0);
            let response_status = Cell::new(status);
            let plan = response::plan();
            let budget = domain.get_mut().try_budget(plan.resident_len(), token.proof())
                .expect("ingress capacity");
            let endpoint = Endpoint::try_new(Route::new(Reply {
                status: &response_status, kind, bytes: b"response", len: 8,
                calls: &calls, encoded: &encoded, dropped: &dropped, allocations: &allocations,
            }), plan).expect("endpoint");
            let mut server = Conn::try_new(&endpoint).expect("server");
            server.ingress().try_bind(budget).expect("ingress budget");
            let mut client = Connection::<ClientRole>::try_new().expect("client");
            let stream = client.streams().headers()
                .request(if head { HEAD } else { GET }, Boundary::End).expect("request");
            server.ingress().ingest(client.output().first()).expect("request input");
            server.transfer().drain(usize::MAX);
            server.drain_events();
            assert_eq!(calls.get(), 1);

            let wire = server.output().first();
            let header = Header::parse(wire).expect("response frame header");
            assert!(header.flags.contains(Flags::END_STREAM));
            let (frame, consumed) = Payload::parse(wire).expect("response frame");
            let headers = match frame {
                Payload::Headers(headers) => Some(headers),
                _ => None,
            }.expect("response HEADERS");
            assert_eq!(consumed, server.output().len(), "no DATA after HEADERS");
            let (_, fields) = Encoded::new(headers.block())
                .try_collect(Decoder::try_new(4096).expect("HPACK decoder"))
                .expect("response metadata");
            assert!(fields.iter().any(|(name, value)| {
                name == b":status" && value.as_slice() == status.as_bytes()
            }));
            assert!(fields.iter().any(|(name, value)| {
                name == TEXT.name() && value.as_slice() == TEXT.value().as_bytes()
            }));
            if head && status == Code::RESET_CONTENT {
                assert!(!fields.iter().any(|(name, _)| name == b"content-length"));
            }
            assert!(server.status().stream_key(stream).is_none());
            server.close();
        });
    }
}

#[test]
fn waits_for_complete_head_and_skips_encoding() {
    for kind in [Kind::Exact, Kind::Bounded] {
        let mut domain = resident::Domain::new();
        region::Token::scope_pinned(Pin::new(&mut domain), |token, domain| {
            let calls = Cell::new(0);
            let encoded = Cell::new(0);
            let dropped = Cell::new(0);
            let allocations = Cell::new(0);
            let response_status = Cell::new(Code::OK);
            let plan = response::plan();
            let budget = domain.get_mut().try_budget(plan.resident_len(), token.proof())
                .expect("ingress capacity");
            let endpoint = Endpoint::try_new(Route::new(Reply {
                status: &response_status, kind, bytes: b"body", len: 4,
                calls: &calls, encoded: &encoded, dropped: &dropped, allocations: &allocations,
            }), plan).expect("endpoint");
            let mut server = Conn::try_new(&endpoint).expect("server");
            server.ingress().try_bind(budget).expect("ingress budget");
            server.ingress().ingest(CLIENT_PREFACE).expect("preface");
            server.ingress().ingest(INITIAL_SETTINGS).expect("settings");
            let stream = Id::new(1).expect("stream");
            let block = Fields::new(&HEAD.map(|field| field.as_record()))
                .try_encode().expect("HEAD block");
            server.ingress().ingest(
                &Frame::new(stream.into_u32(), &block)
                    .try_headers(Boundary::End, Block::More).expect("unfinished HEADERS"),
            ).expect("head input");
            server.transfer().drain(usize::MAX);
            server.drain_events();
            assert_eq!((calls.get(), encoded.get(), dropped.get()), (0, 0, 0));
            assert!(server.output().is_empty());
            assert!(server.status().stream_key(stream).is_some());

            server.ingress().ingest(
                &Frame::new(stream.into_u32(), &[])
                    .try_continue(Block::End).expect("CONTINUATION"),
            ).expect("complete head");
            server.drain_events();
            assert_eq!((calls.get(), encoded.get(), dropped.get()), (1, 0, 1));
            let header = Header::parse(server.output().first()).expect("HEAD response");
            assert!(header.flags.contains(Flags::END_STREAM));
            assert!(server.status().stream_key(stream).is_none());
            server.close();
        });
    }
}

#[test]
fn reject_informational_and_reuse_connection() {
    let mut domain = resident::Domain::new();
    region::Token::scope_pinned(Pin::new(&mut domain), |token, domain| {
        let calls = Cell::new(0);
        let encoded = Cell::new(0);
        let dropped = Cell::new(0);
        let allocations = Cell::new(0);
        let plan = response::plan();
        let budget = domain.get_mut().try_budget(plan.resident_len(), token.proof())
            .expect("ingress capacity");
        let response_status = Cell::new(Code::EARLY_HINTS);
        let reply = Reply {
            status: &response_status, kind: Kind::Fixed, bytes: b"body", len: 4,
            calls: &calls, encoded: &encoded, dropped: &dropped, allocations: &allocations,
        };
        let endpoint = Endpoint::try_new(Route::new(reply), plan).expect("endpoint");
        let mut server = Conn::try_new(&endpoint).expect("server");
        server.ingress().try_bind(budget).expect("ingress budget");
        let mut client = Connection::<ClientRole>::try_new().expect("client");
        let stream = client.streams().headers().request(GET, Boundary::End).expect("request");
        server.ingress().ingest(client.output().first()).expect("request input");
        client.transfer().drain(usize::MAX);
        server.transfer().drain(usize::MAX);
        server.drain_events();
        let (frame, consumed) = Payload::parse(server.output().first()).expect("reset response");
        assert!(matches!(frame, Payload::RstStream(reset)
            if reset.stream_id() == stream && reset.error() == ErrorCode::InternalError));
        assert_eq!(consumed, server.output().len());
        assert!(server.status().stream_key(stream).is_none());
        server.transfer().drain(usize::MAX);

        response_status.set(Code::NO_CONTENT);
        let next = client.streams().headers().request(GET, Boundary::End).expect("next request");
        server.ingress().ingest(client.output().first()).expect("next input");
        server.drain_events();
        assert_eq!(calls.get(), 2);
        let header = Header::parse(server.output().first()).expect("final HEADERS");
        assert!(header.flags.contains(Flags::END_STREAM));
        assert!(server.status().stream_key(next).is_none());
        server.close();
    });
}

#[test]
fn connect_fixed_content() {
    for status in [Code::OK, Code::NO_CONTENT, Code::RESET_CONTENT] {
        let mut domain = resident::Domain::new();
        region::Token::scope_pinned(Pin::new(&mut domain), |token, domain| {
            let calls = Cell::new(0);
            let encoded = Cell::new(0);
            let dropped = Cell::new(0);
            let allocations = Cell::new(0);
            let response_status = Cell::new(status);
            let plan = response::plan();
            let budget = domain.get_mut().try_budget(plan.resident_len(), token.proof())
                .expect("ingress capacity");
            let endpoint = Endpoint::try_new(Route::new(Reply {
                status: &response_status, kind: Kind::Fixed, bytes: b"tunnel", len: 6,
                calls: &calls, encoded: &encoded, dropped: &dropped, allocations: &allocations,
            }), plan).expect("endpoint");
            let mut server = Conn::try_new(&endpoint).expect("server");
            server.ingress().try_bind(budget).expect("ingress budget");
            let mut client = Connection::<ClientRole>::try_new().expect("client");
            let stream = client.streams().headers().request(CONNECT, Boundary::End)
                .expect("CONNECT request");
            server.ingress().ingest(client.output().first()).expect("request input");
            server.transfer().drain(usize::MAX);
            server.drain_events();
            let header = Header::parse(server.output().first()).expect("response HEADERS");
            assert!(!header.flags.contains(Flags::END_STREAM));
            let (frame, consumed) = Payload::parse(server.output().first()).expect("head");
            assert!(matches!(frame, Payload::Headers(_)));
            server.transfer().drain(consumed);
            let (frame, consumed) = Payload::parse(server.output().first()).expect("tunnel DATA");
            assert!(matches!(frame, Payload::Data(data)
                if data.payload() == b"tunnel" && data.boundary() == Boundary::End));
            assert_eq!(consumed, server.output().len());
            assert!(server.status().stream_key(stream).is_none());
            server.close();
        });
    }
}
