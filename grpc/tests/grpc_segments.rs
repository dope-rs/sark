pub mod common;

use common::{
    codec::Bytes,
    grpc::{
        clients,
        native::{DEFAULT_SETTINGS, Peer},
    },
    messages::{Packet, TRUNCATED},
};
use dope::core::io::socket::Listener;
use dope_test::fibers::TEST;
use sark_grpc::{
    Code, Codec as _, client::config::Limits, details::Diagnostic, encode::Prost,
    metadata::Metadata,
};
use sark_h2::frame::{Ack, payload::Payload};

#[test]
fn fragments_keep_owners() {
    let listener = Listener::bind(([127, 0, 0, 1], 0).into()).expect("native peer");
    let limits = Limits::default().try_calls(1).expect("one call");
    let mut retired = clients::Shutdown(None);
    clients::Plan::new(listener.local_addr(), limits, 1).expect("plan")
        .enter_peer(listener, |cause| cause.eliminate(), |app, client, listener| {
            TEST.try_run(app, dope_fiber::fiber!('_ => async move {
                client.wait_active().await.expect("active");
                let mut peer = Peer::accept(listener, DEFAULT_SETTINGS).await;
                let metadata = Metadata::new();
                let mut codec = Bytes;
                let request = Vec::new();
                let mut call = client.poll_unary(b"/proof/Fragment", None, &metadata, &mut codec, &request).await.expect("call");
                while !peer.next(|frame| matches!(frame, Payload::Headers(_))).await {}
                for bytes in [
                    b"\0\0\x14\x01\x04\0\0\0\x01\x88\x0f\x10\x10application/grpc\0\0\x02\0\0\0\0\0\x01\0\0\0\0\x08\x06\0\0\0\0\0fragment".as_slice(),
                    b"\0\0\x06\0\0\0\0\0\x01\0\0\x07\x0a\x05f\0\0\x08\x06\0\0\0\0\0fragment".as_slice(),
                ] {
                    peer.write(bytes).await;
                    while !peer.next(|frame| matches!(frame, Payload::Ping(ping) if ping.ack == Ack::Complete)).await {}
                    assert!(TEST.poll_once(call.recv_raw()).await.is_none());
                }
                peer.write(b"\0\0\x04\0\0\0\0\0\x01irst\0\0\x0f\x01\x05\0\0\0\x01\0\x0bgrpc-status\x010").await;
                let response = call.recv_raw().await.expect("fragment completion").into_payload().expect("payload");
                let decoded = Prost::<Packet>::new().decode(&response).expect("protobuf across native fragments");
                assert_eq!(decoded.data, b"first");
                drop(response);
                drop(call);

                let mut call = client.poll_unary(b"/proof/Decode", None, &metadata, &mut codec, &request).await.expect("same native slot");
                while !peer.next(|frame| matches!(frame, Payload::Headers(head) if head.stream_id().into_u32() == 3)).await {}
                peer.write(b"\0\0\x14\x01\x04\0\0\0\x03\x88\x0f\x10\x10application/grpc\0\0\x0b\0\0\0\0\0\x03\0\0\0\0\x06\x0a\x01x\x0a\x02y\0\0\x0f\x01\x05\0\0\0\x03\0\x0bgrpc-status\x010").await;
                let status = call.recv_raw().await.expect("complete wire message")
                    .into_decoded(&mut Prost::<Packet>::new()).err().expect("typed protobuf error");
                let expected = <Packet as prost::Message>::decode(TRUNCATED).err().expect("same truncated field");
                assert_eq!(status.code(), Code::Internal);
                assert!(matches!(Diagnostic::from(&status), Diagnostic::Decode(actual) if actual == &expected));
                drop(call);
                drop(client.open_bidi(b"/proof/Reused", None, &metadata).await.expect("failed decode releases final owner"));
            })).expect("native segmented response");
        }, &mut retired,
            |native| native.expect("native gRPC runtime"),
        ).expect("runtime");
    assert!(
        retired.0.is_none(),
        "unexpected client retirement: {:?}",
        retired.0
    );
}
