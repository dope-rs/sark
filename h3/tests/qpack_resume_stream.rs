use sark_http::field::metadata::block;
pub mod common;

use std::time::{Duration, Instant};

use common::{
    conn::bridge::Pair,
    field::entry,
    ledger::{Encoder as _, Section as _},
    message::{Frame as _, capacity::Capacity as _},
};
use dope_quic::wire::stream::Id;
use o3::buffer::write::Sink as _;
use sark_core::manifold::stream::Boundary;
use sark_h3::{
    conn::{Error, event::Event, io::Step, options},
    frame::{ErrorCode, STREAM_TYPE_QPACK_ENCODER, TYPE_DATA, TYPE_HEADERS},
    manifold::{Error::H3, Session},
    qpack::{decoder::Error::LiteralEncoding, encoder::Encoder},
};
use sark_http::literal;

#[test]
fn encoder_resumes_request() {
    let dynamic = literal!(entry(b"x-resume", b"retained"));
    let mut encoder = Encoder::try_dynamic(256, 8, 1).expect("encoder");
    encoder.encode_for(8, [dynamic]).expect("dynamic entry");
    let setup = encoder.take_wire();
    let section = encoder
        .encode_for(
            0,
            [
                literal!(entry(b":path", b"/resume")),
                literal!(entry(b":method", b"POST")),
                literal!(entry(b":scheme", b"https")),
                literal!(entry(b":authority", b"example.test")),
                dynamic,
                literal!(entry(b"content-type", b"application/json")),
            ],
        )
        .expect("blocked request");
    assert!(section.is_dynamic());
    let head = section
        .into_wire()
        .try_frame(TYPE_HEADERS)
        .expect("HEADERS frame");
    let data = b"ready".try_frame(TYPE_DATA).expect("DATA frame");
    let mut input = Vec::new();
    input
        .write_slices([STREAM_TYPE_QPACK_ENCODER.pack().as_ref(), &setup])
        .expect("encoder input");

    let Pair {
        mut server,
        mut client,
        mut space,
    } = Pair::try_new().expect("QUIC pair");
    let mut config = options::Config::qpack();
    config.streams.capacity = 1;
    let mut h3 = Session::<_, block::Plan>::with_config(config).expect("H3 server");
    let id = client.access(|mut scope| scope.sender().open_bidi().expect("request stream").id());
    assert_eq!(id, Id::ZERO);
    let mut now = Instant::now();
    for (bytes, finish) in [(&head, false), (&data, true)] {
        client.access(|mut scope| {
            let send = scope.registry().resolve_send(id).expect("request stream");
            scope.sender().send(send, bytes).expect("request bytes");
            if finish {
                scope.sender().finish(send).expect("request FIN");
            }
        });
        now = client.view().send_at(now + Duration::from_millis(1));
        Pair::try_send(&mut space, &mut client, &mut server, now).expect("request transfer");
        Pair::try_receive(&mut h3, &mut server).expect("blocked ingress");
        server.access(|mut scope| {
            assert!(matches!(
                h3.ingress().consume(&mut scope, |_| ()),
                Ok(Step::Idle)
            ));
        });
    }
    client.access(|mut scope| {
        let send = scope.sender().open_uni().expect("encoder stream");
        assert_eq!(send.id().get(), 2);
        scope.sender().send(send, &input).expect("encoder bytes");
    });
    now = client.view().send_at(now + Duration::from_millis(1));
    Pair::try_send(&mut space, &mut client, &mut server, now).expect("encoder transfer");
    Pair::try_receive(&mut h3, &mut server).expect("encoder ingress");
    server.access(|mut scope| {
        let head = h3
            .ingress()
            .consume(&mut scope, |event| {
                matches!(event, Event::Headers { message, head }
                    if message.stream_id() == id && message.boundary() == Boundary::More
                        && head.fields().get(b":path") == Some(b"/resume".as_slice())
                        && head.fields().get(b":method") == Some(b"POST".as_slice())
                        && head.fields().get(b"x-resume") == Some(b"retained".as_slice())
                        && head.fields().get(b"content-type") == Some(b"application/json".as_slice()))
            })
            .expect("consume headers");
        assert!(matches!(head, Step::Item(true)));
        let data = h3
            .ingress()
            .consume(&mut scope, |event| {
                matches!(event, Event::Data { message, data: Some(data) }
                    if message.stream_id() == id && message.boundary() == Boundary::End
                        && data.into_iter().flatten().eq(b"ready"))
            })
            .expect("consume resumed DATA");
        assert!(matches!(data, Step::Item(true)));
    });

    server
        .access(|mut scope| h3.egress().start_scope(&mut scope))
        .expect("open decoder stream");
    now = server.view().send_at(now + Duration::from_millis(1));
    Pair::try_send(&mut space, &mut server, &mut client, now).expect("feedback transfer");
    let wire = client.access(|mut scope| {
        let decoder = scope
            .registry()
            .resolve_recv(Id::new(7).expect("decoder stream"))
            .expect("feedback stream");
        scope.receiver().recv(decoder, ()).expect("feedback")
    });
    let feedback = wire.strip_prefix(&[3]).expect("decoder stream type");
    assert_eq!(feedback, [1, 0x80]);
    assert_eq!(encoder.ingest(feedback).expect("acknowledgment"), 2);
}

#[test]
fn bad_huffman() {
    let Pair {
        mut server,
        mut client,
        mut space,
    } = Pair::try_new().expect("QUIC pair");
    let mut h3 = Session::<_, block::Plan>::new().expect("H3 server");
    let id = client.access(|mut scope| {
        let stream = scope.sender().open_bidi().expect("request stream");
        scope
            .sender()
            .send(stream.send(), &[1, 6, 0, 0, 0x51, 0x82, 0])
            .expect("partial Huffman literal");
        stream.id()
    });
    let now = client.view().send_at(Instant::now());
    Pair::try_send(&mut space, &mut client, &mut server, now).expect("request transfer");
    Pair::try_receive(&mut h3, &mut server).expect("incomplete HEADERS");
    server.access(|mut scope| {
        assert!(matches!(
            h3.ingress().consume(&mut scope, |_| ()),
            Ok(Step::Idle)
        ));
    });
    client.access(|mut scope| {
        let send = scope.registry().resolve_send(id).expect("request stream");
        scope.sender().send(send, &[0]).expect("invalid padding");
        scope.sender().finish(send).expect("request FIN");
    });
    let now = client.view().send_at(now + Duration::from_millis(1));
    Pair::try_send(&mut space, &mut client, &mut server, now).expect("final byte");
    assert!(matches!(
        Pair::try_receive(&mut h3, &mut server),
        Err(H3(error)) if error == Error::Qpack(LiteralEncoding)
            && error.code::<false>() == ErrorCode::QpackDecompressionFailed
    ));
}
