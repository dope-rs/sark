use std::ops::ControlFlow;

use o3::buffer::{pool, segments};
use sark_h2::{
    conn::{config::capacity, event::Event},
    frame::numbers::ErrorCode,
    stream::State,
};
use sark_http::field;

use crate::common::headers::{self, entry};

pub mod common;

use sark_core::manifold::stream::Boundary;
use sark_h2::{
    ClientRole, ServerRole,
    conn::{
        Error,
        config::{Config, Settings},
        machine::{Connection, streams::Writer},
    },
    hpack::encode::fields,
    stream::Id,
};

use crate::common::{
    capacity::{POST, Upload},
    protocol::Session,
};

#[test]
fn large_block_grows_output() {
    let mut client = Connection::<ClientRole>::try_new().expect("construct the default client");
    let before = client.queued();
    let stream = client
        .streams()
        .headers()
        .request(
            [
                field::literal!(entry(b":method", b"POST")),
                field::literal!(entry(b":scheme", b"https")),
                field::literal!(entry(b":path", b"/proof.Admission/Commit")),
                field::literal!(entry(b":authority", b"localhost")),
                field::literal!(entry(b"content-type", b"application/grpc")),
                field::literal!(entry(b"te", b"trailers")),
                field::literal!(entry(
                    b"x-capacity-regression",
                    b"the-logical-egress-budget-must-not-be-confused-with-readable-ring-bytes",
                )),
            ],
            Boundary::More,
        )
        .expect("admit a header block larger than the client preface");
    assert!((stream) == (Id::FIRST_CLIENT));
    assert!(client.queued() > before);
}

#[test]
fn continuation_retries() {
    use sark_core::manifold::client::io;
    use sark_h2::frame::{
        self,
        layout::Header,
        numbers::{Flags, Type},
    };

    for (length, flags) in [
        (16_363, Flags::END_STREAM | Flags::END_HEADERS),
        (20 * 1024, Flags::END_STREAM),
    ] {
        let config = Config {
            local_settings: Settings {
                max_header_list_size: Some(32_768),
                ..Settings::DEFAULT
            },
            hpack_encoder: capacity::Encoder {
                header_list: 24 * 1024,
                ..Default::default()
            },
            outbound_capacity: 65_536,
            ..Config::default()
        };
        let mut client = Connection::<ClientRole>::with_config(config).expect("request client");
        let mut server = Connection::<ServerRole>::with_config(config).expect("request peer");
        let value = vec![b'~'; length];
        let id = client
            .streams()
            .headers()
            .request(
                [
                    field::literal!(entry(b":method", b"GET")),
                    field::literal!(entry(b":scheme", b"http")),
                    field::literal!(entry(b":path", b"/")),
                    field::literal!(entry(b":authority", b"localhost")),
                    entry(b"x-span", &value).expect("plain header value"),
                ],
                Boundary::End,
            )
            .expect("retain framed headers");
        let queued = client.queued();
        let prefixes = pool::Pool::try_new(1, 256).expect("transfer prefix pool");
        let prepared = client
            .transfer()
            .prepare(prefixes.cursor().expect("prefix slot"))
            .ok()
            .expect("prepare retained headers");
        let offered = prepared.try_bind().expect("bind retained headers");
        assert!(matches!(&offered, io::Offer::Body(_)));
        drop(offered);
        assert_eq!(prefixes.available(), 1);
        assert_eq!(client.queued(), queued);

        let mut prefix = [0; 256];
        let (len, body) = match client
            .transfer()
            .take_write(&mut prefix)
            .expect("retry retained headers")
        {
            io::Output::Split {
                prefix_len: len,
                body,
            } => Some((len, body)),
            io::Output::Buffered(_) => None,
        }
        .expect("retained headers");
        assert_eq!(client.queued(), 0);
        let mut parts = Some(body);
        let body = match segments::raw::Part::next(&mut parts).expect("retained header owner") {
            segments::raw::Part::Contiguous(owner) => owner,
            segments::raw::Part::Ranges(_, never) => match never {},
        };
        assert!(parts.is_none(), "one retained header owner");
        let first = Header::parse(body.as_ref()).expect("HEADERS frame");
        assert_eq!(
            (
                first.kind,
                first.length.into_usize(),
                first.flags.0,
                first.stream_id
            ),
            (Type::Headers, 16_384, flags, id)
        );
        let offset = frame::HEADER_LEN + first.length.into_usize();
        if flags == Flags::END_STREAM {
            let last = Header::parse(&body.as_ref()[offset..]).expect("CONTINUATION frame");
            assert_eq!(
                (last.kind, last.flags.0, last.stream_id),
                (Type::Continuation, Flags::END_HEADERS, id)
            );
            assert_eq!(
                offset + frame::HEADER_LEN + last.length.into_usize(),
                body.len().get()
            );
        } else {
            assert_eq!(offset, body.len().get());
        }

        let _ = server
            .ingress()
            .ingest(&prefix[..len])
            .expect("peer preface");
        let _ = server
            .ingress()
            .ingest_owned(
                body.into_storage()
                    .try_detach()
                    .expect("independent header owner"),
            )
            .expect("decode retained headers");
        let mut found = false;
        while let Some(event) = Session::new(&mut server)
            .try_event()
            .expect("decode request")
        {
            if let Event::Head {
                stream_id: sid,
                boundary,
                head,
            } = &event
            {
                assert_eq!(sid.id(), id);
                assert_eq!(*boundary, Boundary::End);
                assert_eq!(head.fields().get(b"x-span"), Some(value.as_slice()));
                found = true;
            }
        }
        assert!(found);
    }
}

#[test]
fn request_reuses_id() {
    let mut client = Connection::<ClientRole>::with_config(Config {
        outbound_capacity: 128,
        ..Config::default()
    })
    .expect("construct the constrained request client");
    client.transfer().drain(usize::MAX);
    for opaque in 0..7 {
        client
            .control()
            .ping([opaque; 8])
            .expect("fill request output with a ping");
    }
    let error = client
        .streams()
        .headers()
        .request(headers::GET, Boundary::End);
    assert!(
        error.as_ref().is_err_and(|error| matches!(error,
            Error::OutputAppend(cause)
                if cause.into_parts().0.get() > 9 && cause.into_parts().1 == 9
        )),
        "{error:?}"
    );
    assert_eq!(client.status().streams().active_len(), 0);
    assert!(!client.status().streams().get(Id::FIRST_CLIENT).is_some());

    client.transfer().drain(usize::MAX);
    assert!(
        (client
            .streams()
            .headers()
            .request(headers::GET, Boundary::End)
            .expect("reuse the first stream id after rejection"))
            == (Id::FIRST_CLIENT)
    );
    client.transfer().drain(usize::MAX);
    assert_eq!(
        client
            .streams()
            .headers()
            .request(headers::GET, Boundary::End)
            .expect("advance the stream id after admission"),
        Id::new(3).expect("second client stream")
    );
}

#[test]
fn headers_ignore_headroom() {
    let (mut client, mut server, open) = Upload::new(Config {
        recv_window_target: 65_535,
        outbound_capacity: 64,
        ..Config::default()
    })
    .try_connect()
    .expect("capacity fixture");
    for opaque in 0..3 {
        server
            .control()
            .ping([opaque; 8])
            .expect("fill unrelated server output with a ping");
    }
    let open = server
        .status()
        .streams()
        .get(open)
        .map(|(key, _)| key)
        .expect("current upload generation");
    server.streams().cancel(open, ErrorCode::Cancel);
    let out_len = server.queued();
    assert_eq!(out_len, 64);

    let id = client
        .streams()
        .headers()
        .request(POST, Boundary::More)
        .expect("capacity fixture");
    let _ = server
        .ingress()
        .ingest(client.output().0)
        .expect("ingest headers without consuming egress headroom");
    assert_eq!(server.queued(), out_len);
    assert!(matches!(
        Session::new(&mut server).try_event().expect("decode input"),
        Some(Event::Head {
        stream_id: received,
        ..
    }) if received == id
    ));
}

#[test]
fn peer_limit_is_atomic() {
    let mut settings = Settings::DEFAULT;
    settings.max_header_list_size = Some(48);
    let mut client = Connection::<ClientRole>::with_config(Config {
        local_settings: settings,
        recv_window_target: 65_535,
        ..Config::default()
    })
    .expect("construct the limited peer client");
    let id = client
        .streams()
        .headers()
        .request(POST, Boundary::More)
        .expect("capacity fixture");
    let mut server = Connection::<ServerRole>::try_new().expect("construct the response server");
    let _ = server
        .ingress()
        .ingest(client.output().0)
        .expect("ingest the limited peer request");
    Session::new(&mut server).try_drain().expect("drain input");
    server.transfer().drain(usize::MAX);
    let state = server
        .status()
        .streams()
        .get(id)
        .map(|(_, value)| value.state());

    assert!(matches!(
        server.streams().headers().respond(
            id,
            [
                field::literal!(entry(b":status", b"200")),
                field::literal!(entry(b"x", b"v"))
            ],
            Boundary::End,
        ),
        Err(Error::HeaderEncode(fields::Error::List {
            used: 42,
            name: 1,
            value: 1,
            limit: 48,
        }))
    ));
    assert!(
        (server
            .status()
            .streams()
            .get(id)
            .map(|(_, value)| value.state()))
            == (state),
        "a rejected block must not commit the stream transition"
    );
    assert_eq!(server.queued(), 0);

    server
        .streams()
        .headers()
        .respond(
            id,
            [field::literal!(entry(b":status", b"200"))],
            Boundary::End,
        )
        .expect("send a response within the peer header-list limit");
    assert!(
        (server
            .status()
            .streams()
            .get(id)
            .map(|(_, value)| value.state()))
            == (Some(State::HalfClosedLocal))
    );
}

#[test]
fn local_limit_is_atomic() {
    let mut client = Connection::<ClientRole>::try_new().expect("construct the response client");
    let id = client
        .streams()
        .headers()
        .request(POST, Boundary::More)
        .expect("capacity fixture");
    let mut server = Connection::<ServerRole>::with_config(Config {
        outbound_capacity: 64,
        hpack_encoder: capacity::Encoder {
            header_list: 48,
            ..Default::default()
        },
        ..Config::default()
    })
    .expect("construct the locally bounded response server");
    let _ = server
        .ingress()
        .ingest(client.output().0)
        .expect("ingest the response request");
    Session::new(&mut server).try_drain().expect("drain input");
    server.transfer().drain(usize::MAX);
    let active = server.status().streams().get(id);
    let state = active.map(|(_, value)| value.state());
    let key = active.map(|(key, _)| key).expect("response stream");
    for opaque in 0..3 {
        server
            .control()
            .ping([opaque; 8])
            .expect("fill response output");
    }

    let (writer, result) = Writer::headers(
        &mut server,
        key,
        [
            field::literal!(entry(b":status", b"200")),
            field::literal!(entry(b"x", b"v")),
        ],
        Boundary::End,
        &mut false,
    )
    .expect("response stream");
    writer.finish().expect("finish the admitted stream");
    assert!(matches!(
        result,
        Err(Error::HeaderEncode(fields::Error::List {
            used: 42,
            name: 1,
            value: 1,
            limit: 48,
        }))
    ));
    assert!(
        (server
            .status()
            .streams()
            .get(id)
            .map(|(_, value)| value.state()))
            == (state)
    );
    assert_eq!(server.queued(), 51);

    server.transfer().drain(usize::MAX);
    let (writer, result) = Writer::headers(
        &mut server,
        key,
        [field::literal!(entry(b":status", b"200"))],
        Boundary::End,
        &mut false,
    )
    .expect("response stream");
    writer.finish().expect("finish the admitted stream");
    assert!(matches!(result, Ok(ControlFlow::Continue(()))));
}
