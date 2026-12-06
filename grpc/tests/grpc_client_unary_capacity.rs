pub mod common;

use common::{
    codec::Matches as _,
    grpc::{
        clients,
        native::{DEFAULT_SETTINGS, Peer},
    },
};
use dope::core::{executor::task::Task, io::socket::Listener};
use dope_test::fibers::TEST;
use prost::bytes::Buf as _;
use sark_grpc::{
    client::config::{Input, Limits},
    encode::Bytes,
    metadata::Metadata,
};
use sark_h2::frame::payload::Payload;

#[test]
fn consumed_payload_blocks() {
    let listener = Listener::bind(([127, 0, 0, 1], 0).into()).expect("native peer");
    let limits = Limits::default()
        .try_calls(2)
        .expect("two calls")
        .try_input(Input::try_new(2, 2, 2, 1, 1024).expect("one retained node"))
        .expect("input");
    let mut retired = clients::Shutdown(None);
    clients::Plan::new(listener.local_addr(), limits, 2).expect("plan")
        .enter_peer(listener, |cause| cause.eliminate(), |app, client, listener| {
            TEST.try_run(app, dope_fiber::fiber!('_ => async move {
                client.wait_active().await.expect("active");
                let mut peer = Peer::accept(listener, DEFAULT_SETTINGS).await;
                let metadata = Metadata::new();
                let request = [];
                let mut codec = Bytes;
                let mut first = client.poll_unary(b"/proof/First", None, &metadata, &mut codec, &request).await.expect("first");
                let second = client.open_request(b"/proof/Second", None, &metadata).await.expect("second");
                let mut task = Task::new(second.finish(Bytes));
                let mut finish = std::pin::Pin::new(&mut task);
                assert!(TEST.poll_once(finish.as_mut()).await.is_none());
                while !peer.next(|frame| matches!(frame, Payload::Headers(head) if head.stream_id().into_u32() == 3)).await {}
                peer.write(b"\0\0\x14\x01\x04\0\0\0\x01\x88\x0f\x10\x10application/grpc\0\0\x0a\0\0\0\0\0\x01\0\0\0\0\x05first\0\0\x0f\x01\x05\0\0\0\x01\0\x0bgrpc-status\x010").await;
                let held = first.recv_raw().await.expect("first completion").into_payload().expect("first payload");
                {
                    let mut cursor = held.cursor();
                    assert_eq!(cursor.remaining(), 5);
                    for byte in b"first" { assert_eq!(cursor.get_u8(), *byte); }
                }
                peer.write(b"\0\0\x14\x01\x04\0\0\0\x03\x88\x0f\x10\x10application/grpc\0\0\x0b\0\0\0\0\0\x03\0\0\0\0\x06second\0\0\x0f\x01\x05\0\0\0\x03\0\x0bgrpc-status\x010").await;
                drop(peer);
                assert!(TEST.poll_once(finish.as_mut()).await.is_none());
                drop(held);
                let _reconnected = Peer::accept(listener, DEFAULT_SETTINGS).await;
                let response = finish.as_mut().await.expect("released node wakes pending finish");
                assert!(response.matches(b"second"));
            })).expect("native retained response");
        }, &mut retired,
            |native| native.expect("native gRPC runtime"),
        ).expect("runtime");
    assert!(
        retired.0.is_none(),
        "unexpected client retirement: {:?}",
        retired.0
    );
}
