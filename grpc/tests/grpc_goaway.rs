pub mod common;

use common::grpc::{
    clients,
    native::{DEFAULT_SETTINGS, Peer},
};
use dope::core::io::socket::Listener;
use dope_test::fibers::TEST;
use prost::bytes::Buf as _;
use sark_grpc::{
    Code, Reason,
    client::{
        config::{Input, Limits},
        manifold::Error,
        receive::Decoded,
    },
    details::Diagnostic,
    encode::Bytes,
    metadata::Metadata,
};
use sark_h2::frame::payload::Payload;

#[test]
fn graceful() {
    for (graceful, followup) in [(true, false), (false, false), (true, true)] {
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
                    let request = [];
                    let mut codec = Bytes;
                    let mut first = client.poll_unary(b"/proof/First", None, &metadata, &mut codec, &request).await.expect("first");
                    let mut second = client.poll_unary(b"/proof/Second", None, &metadata, &mut codec, &request).await.expect("second");
                    let mut stream = client.stream(b"/proof/Stream", None, &metadata, Bytes, &request).await.expect("stream");
                    while !peer.next(|frame| matches!(frame, Payload::Headers(head) if head.stream_id().into_u32() == 5)).await {}
                    peer.write(if graceful {
                        b"\0\0\x08\x07\0\0\0\0\0\0\0\0\x01\0\0\0\0"
                    } else {
                        b"\0\0\x14\x01\x04\0\0\0\x05\x88\x0f\x10\x10application/grpc\0\0\x08\x07\0\0\0\0\0\0\0\0\x05\0\0\0\x01"
                    }).await;
                    if followup {
                        peer.write(b"\0\0\x08\x07\0\0\0\0\0\0\0\0\x01\0\0\0\x01").await;
                        let Err(Error::Protocol(status)) = first.recv_raw().await else { panic!("first"); };
                        assert!(matches!(Diagnostic::from(&status), Diagnostic::Local { code: Code::Unavailable, reason: Reason::ShutdownFailed }));
                    }
                    let Error::Protocol(status) = second.recv_raw().await.err().expect("GOAWAY rejection") else { panic!("protocol"); };
                    let reason = if graceful { Reason::ShutdownPending } else { Reason::ShutdownFailed };
                    assert!(matches!(Diagnostic::from(&status), Diagnostic::Local { code: Code::Unavailable, reason: actual } if actual == reason));
                    if graceful && !followup {
                        drop(stream);
                        assert!(TEST.poll_once(first.recv_raw()).await.is_none());
                        peer.write(b"\0\0\x14\x01\x04\0\0\0\x01\x88\x0f\x10\x10application/grpc\0\0\x06\0\0\0\0\0\x01\0\0\0\0\x01x\0\0\x0f\x01\x05\0\0\0\x01\0\x0bgrpc-status\x010").await;
                        let frame = first.recv_raw().await.expect("accepted call completes after GOAWAY").into_payload().expect("payload");
                        let mut cursor = frame.cursor();
                        assert_eq!(cursor.remaining(), 1);
                        assert_eq!(cursor.get_u8(), b'x');
                    } else if !graceful {
                        assert!(matches!(&*stream.recv(Bytes).await.expect("queued headers"), Decoded::Headers { .. }));
                        let Err(Error::Protocol(status)) = stream.recv(Bytes).await else { panic!("stream"); };
                        assert_eq!(status.code(), Code::Unavailable);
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
