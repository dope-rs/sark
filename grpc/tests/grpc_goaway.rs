pub mod common;

use common::{
    codec::Bytes,
    grpc::{
        clients,
        native::{DEFAULT_SETTINGS, Peer},
    },
};
use dope::core::io::socket::Listener;
use dope_test::fibers::TEST;
use prost::bytes::Buf as _;
use sark_grpc::{
    Code,
    client::{
        config::{Input, Limits},
        manifold::Error,
    },
    metadata::Metadata,
};
use sark_h2::frame::payload::Payload;

#[test]
fn graceful() {
    for graceful in [true, false] {
        let listener = Listener::bind(([127, 0, 0, 1], 0).into()).expect("native peer");
        let defaults = Input::default();
        let limits = Limits::default()
            .try_calls(3)
            .expect("three calls")
            .try_input(
                Input::try_new(
                    1,
                    defaults.events(),
                    defaults.messages(),
                    defaults.segments(),
                    defaults.bytes(),
                )
                .expect("one completion"),
            )
            .expect("input");
        let mut retired = clients::Shutdown(None);
        clients::Plan::new(listener.local_addr(), limits, 3).expect("plan")
            .enter_peer(listener, |cause| cause.eliminate(), |app, client, listener| {
                TEST.try_run(app, dope_fiber::fiber!('_ => async move {
                    client.wait_active().await.expect("active");
                    let mut peer = Peer::accept(listener, DEFAULT_SETTINGS).await;
                    let metadata = Metadata::new();
                    let request = Vec::new();
                    let mut codec = Bytes;
                    let mut first = client.poll_unary(b"/proof/First", None, &metadata, &mut codec, &request).await.expect("first");
                    let mut second = client.poll_unary(b"/proof/Second", None, &metadata, &mut codec, &request).await.expect("second");
                    let canceled = client.poll_unary(b"/proof/Cancel", None, &metadata, &mut codec, &request).await.expect("canceled");
                    while !peer.next(|frame| matches!(frame, Payload::Headers(head) if head.stream_id().into_u32() == 5)).await {}
                    peer.write(if graceful {
                        b"\0\0\x08\x07\0\0\0\0\0\0\0\0\x01\0\0\0\0"
                    } else {
                        b"\0\0\x08\x07\0\0\0\0\0\0\0\0\x05\0\0\0\x01"
                    }).await;
                    drop(canceled);
                    let Error::Protocol(status) = second.recv_raw().await.err().expect("GOAWAY rejection") else { panic!("protocol"); };
                    assert_eq!(status.code(), Code::Unavailable);
                    if graceful {
                        assert!(TEST.poll_once(first.recv_raw()).await.is_none());
                        peer.write(b"\0\0\x14\x01\x04\0\0\0\x01\x88\x0f\x10\x10application/grpc\0\0\x06\0\0\0\0\0\x01\0\0\0\0\x01x\0\0\x0f\x01\x05\0\0\0\x01\0\x0bgrpc-status\x010").await;
                        let frame = first.recv_raw().await.expect("accepted call completes after GOAWAY").into_payload().expect("payload");
                        let mut cursor = frame.cursor();
                        assert_eq!(cursor.remaining(), 1);
                        assert_eq!(cursor.get_u8(), b'x');
                    } else {
                        let Error::Protocol(status) = first.recv_raw().await.err().expect("connection error rejects accepted range") else { panic!("protocol"); };
                        assert_eq!(status.code(), Code::Unavailable);
                    }
                })).expect("native GOAWAY completion");
            }, &mut retired,
                |native| native.expect("native gRPC runtime"),
            ).expect("runtime");
        assert!(
            retired.0.is_none(),
            "unexpected client retirement: {:?}",
            retired.0
        );
    }
}
