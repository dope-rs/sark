use sark_h3::qpack::encoder::Encoder;
use sark_http::field::literal;
use sark_http::field::metadata::block;

use crate::common::{conn::bridge::Pair, field::entry};

pub mod common;

use std::time::{Duration, Instant};

use dope_quic::wire::stream::Id;
use o3::buffer::write::Sink;
use sark_core::manifold::stream::Boundary;
use sark_h3::{
    conn::{event::Event, io::Step, options},
    frame::{Payload, STREAM_TYPE_QPACK_ENCODER, TYPE_DATA, TYPE_HEADERS},
    manifold::Session,
};

#[test]
fn blocked_credit_is_split() {
    let dynamic = literal!(entry(b"x-held-credit", b"retained"));
    let mut encoder = Encoder::try_bounded(256, 8).expect("fixture QPACK capacities must be valid");
    encoder.set_blocked(1);
    encoder
        .encode_for(8, [dynamic])
        .expect("fixture dynamic entry must be encodable");
    let setup = encoder.take_wire();
    let mut block = Vec::new();
    encoder
        .encode(
            0,
            [
                literal!(entry(b":method", b"POST")),
                literal!(entry(b":scheme", b"https")),
                literal!(entry(b":authority", b"example.test")),
                literal!(entry(b":path", b"/blocked")),
                dynamic,
            ],
            &mut block,
        )
        .expect("blocked request section must be encodable");
    let mut request = Vec::new();
    Payload::encode(TYPE_HEADERS, &block, &mut request)
        .expect("request HEADERS frame must be encodable");
    let credit = request.len() as u64;
    let mut data = Vec::new();
    Payload::encode(TYPE_DATA, b"after-progress", &mut data)
        .expect("request DATA frame must be encodable");
    let mut input = Vec::new();
    input
        .write_slices([STREAM_TYPE_QPACK_ENCODER.pack().as_ref(), &setup])
        .expect("encoder stream instructions");

    let Pair {
        mut server,
        mut client,
        mut space,
    } = Pair::try_with(
        Pair::try_credit(credit).expect("bridge credit"),
        Pair::try_credit(credit).expect("bridge credit"),
    )
    .expect("QUIC bridge fixture");
    let mut h3 = Session::<_, block::Plan>::with_config(options::Config {
        qpack: options::Qpack {
            decoder: options::Decode {
                table_bytes: 256,
                blocked_streams: 1,
            },
            ..options::Qpack::default()
        },
        ..options::Config::default()
    })
    .expect("fixed bridge scenario must create a server session");

    let stream = client.access(|mut scope| {
        let stream = scope
            .sender()
            .open_bidi()
            .expect("request stream must be admissible");
        scope
            .sender()
            .send(stream.send(), &request)
            .expect("request HEADERS bytes must be admissible");
        scope
            .sender()
            .send(stream.send(), &data)
            .expect("request DATA bytes must be admissible");
        scope
            .sender()
            .finish(stream.send())
            .expect("request stream must be finishable");
        stream.id()
    });
    assert_eq!(stream.get(), 0);

    let req_at = Instant::now();
    Pair::try_send(&mut space, &mut client, &mut server, req_at).expect("QUIC bridge transfer");
    Pair::try_receive(&mut h3, &mut server).expect("HTTP/3 bridge ingress");
    server.access(|mut scope| {
        assert!(matches!(
            h3.ingress()
                .consume(&mut scope, |_| ())
                .expect("blocked request"),
            Step::Idle
        ));
    });

    Pair::try_send(&mut space, &mut server, &mut client, req_at).expect("QUIC bridge transfer");
    Pair::try_send(&mut space, &mut client, &mut server, req_at).expect("QUIC bridge transfer");
    Pair::try_receive(&mut h3, &mut server).expect("HTTP/3 bridge ingress");
    server.access(|mut scope| {
        assert!(matches!(
            h3.ingress()
                .consume(&mut scope, |_| ())
                .expect("blocked request"),
            Step::Idle
        ));
    });

    let qpack_id = client.access(|mut scope| {
        let qpack_id = scope
            .sender()
            .open_uni()
            .expect("QPACK encoder stream must be admissible");
        scope
            .sender()
            .send(qpack_id, &input)
            .expect("QPACK encoder bytes must be admissible");
        qpack_id.id()
    });
    assert_eq!(qpack_id.get(), 2);
    let enc_at = req_at + Duration::from_millis(1);
    Pair::try_send(&mut space, &mut client, &mut server, enc_at).expect("QUIC bridge transfer");
    Pair::try_receive(&mut h3, &mut server).expect("HTTP/3 bridge ingress");
    server.access(|mut scope| {
        let headers = h3.ingress().consume(&mut scope, |event| {
            matches!(event, Event::Headers { message, .. } if message.stream_id() == Id::ZERO)
        }).expect("unblocked request headers");
        assert!(matches!(headers, Step::Item(true)));
        assert!(matches!(
            h3.ingress()
                .consume(&mut scope, |_| ())
                .expect("server events"),
            Step::Idle
        ));
    });

    Pair::try_send(&mut space, &mut server, &mut client, enc_at).expect("QUIC bridge transfer");
    Pair::try_send(&mut space, &mut client, &mut server, enc_at).expect("QUIC bridge transfer");
    Pair::try_receive(&mut h3, &mut server).expect("HTTP/3 bridge ingress");
    server.access(|mut scope| {
        let data = h3
            .ingress()
            .consume(&mut scope, |event| {
                matches!(event, Event::Data { data: Some(data), message }
                if data.into_iter().flatten().eq(b"after-progress")
                    && matches!(message.boundary(), Boundary::End))
            })
            .expect("released request DATA");
        assert!(matches!(data, Step::Item(true)));
        assert!(matches!(
            h3.ingress()
                .consume(&mut scope, |_| ())
                .expect("server events"),
            Step::Idle
        ));
    });
}
