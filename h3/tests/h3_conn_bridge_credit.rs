use sark_h3::qpack::encoder::Encoder;
use sark_http::field::metadata::block;
use sark_http::literal;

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
fn releases_prior_stream() {
    use sark_h3::{
        conn::{Connection, io::Receive},
        link::{self, Handoff, Pump, Recv as _, Status},
    };

    use crate::common::{conn::Connection as _, ledger::owner::Held};

    let first = Id::new(2).expect("client uni");
    let next = Id::new((1 << 44) + 2).expect("same bucket");
    let mut conn = Connection::<_, _, block::Plan>::try_qpack().expect("two credit slots");
    let mut peer = Held::default();
    peer.try_push(first.get(), vec![0x21])
        .expect("unknown stream");
    let link::Receive::Segment {
        bytes,
        boundary,
        credit,
    } = peer.recv_stream(first).expect("first owner")
    else {
        unreachable!("segment")
    };
    assert!(matches!(
        Receive::new(&mut conn).hold(first, bytes, boundary),
        Handoff::Accepted(Ok(Status::Open))
    ));
    peer.accept(credit).expect("first credit");
    peer.try_push(next.get(), vec![0x21, 0xaa])
        .expect("second owner");
    peer.finished.insert(next.get());
    Pump::new(&mut peer, &mut conn)
        .event(next)
        .expect("release both");
    assert_eq!(peer.released, [(first.get(), 1), (next.get(), 2)]);
}

#[test]
fn deferred_stream_credit() {
    use crate::common::{conn::build::Fields as _, message::promise::Authority};
    use dope_quic::conn::{life::options::Options, stream::Error};

    let client = Pair::try_config().expect("client limits");
    let params = client
        .params()
        .to_builder()
        .bidi_count(1)
        .try_build()
        .expect("one request at a time");
    let Pair {
        mut server,
        mut client,
        mut space,
    } = Pair::try_with(Options::try_from(params).expect("server limits"), client)
        .expect("QUIC pair");
    let mut config = options::Config::default();
    config.ingress.event_capacity = 1;
    let mut h3 = Session::<_, block::Plan>::with_config(config).expect("one receipt slot");
    let mut wire = Authority.try_headers().expect("request HEADERS");
    for _ in 0..65 {
        wire.extend_from_slice(&[0x21, 0]);
    }
    Payload::encode(TYPE_DATA, b"x", &mut wire).expect("last DATA");
    let id = client.access(|mut scope| {
        let send = scope.sender().open_bidi().expect("first request").send();
        scope.sender().send(send, &wire).expect("request");
        scope.sender().finish(send).expect("FIN");
        send.id()
    });
    let mut now = client.view().send_at(Instant::now());
    Pair::try_send(&mut space, &mut client, &mut server, now).expect("request transfer");
    Pair::try_receive(&mut h3, &mut server).expect("ingress");
    server.access(|mut scope| {
        let mut ingress = h3.ingress();
        assert!(matches!(
            ingress.consume(&mut scope, Event::stream_id).expect("HEADERS"),
            Step::Item(Some(stream)) if stream == id
        ));
        for _ in 0..2 {
            assert!(matches!(
                ingress
                    .consume(&mut scope, Event::stream_id)
                    .expect("defer"),
                Step::More
            ));
        }
        h3.send()
            .headers(id, [literal!(entry(b":status", b"200"))], Boundary::End)
            .expect("reply");
        h3.egress().settle_scope(&mut scope).expect("handoff");
    });
    now = server.view().send_at(now);
    Pair::try_send(&mut space, &mut server, &mut client, now).expect("reply transfer");
    now = client.view().send_at(now + Duration::from_millis(30));
    Pair::try_send(&mut space, &mut client, &mut server, now).expect("reply ACK");
    assert!(server.view().try_done(id).expect("send half"));
    for done in [false, true] {
        if done {
            server.access(|mut scope| {
                let end = h3.ingress().consume(&mut scope, |event| {
                    matches!(event, Event::Data { message, data: Some(data) }
                        if message.stream_id() == id && message.boundary() == Boundary::End
                            && data.into_iter().flatten().eq(b"x"))
                });
                assert!(matches!(end, Ok(Step::Item(true))));
            });
        }
        now = server.view().send_at(now);
        Pair::try_send(&mut space, &mut server, &mut client, now).expect("stream grants");
        client.access(|mut scope| {
            if done {
                let next = scope.sender().open_bidi().expect("returned stream credit");
                assert_eq!(next.id().number(), id.number() + 1);
            }
            assert!(matches!(scope.sender().open_bidi(), Err(Error::PeerLimit)));
        });
    }
}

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
