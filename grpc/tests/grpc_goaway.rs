use crate::common::Probe as _;
pub mod common;

use common::codec::Matches as _;
use common::grpc::{
    clients,
    native::{DEFAULT_SETTINGS, Peer},
};
use dope::core::io::socket::Listener;
use dope_test::turn::TEST;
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
                        let frame = first.recv_raw().await.expect("accepted call completes after GOAWAY").into_decoded(&mut Bytes).expect("payload");
                        assert!(frame.matches(b"x"));
                    } else if !graceful {
                        assert!(matches!(&*stream.recv(Bytes).await.expect("queued headers"), Decoded::Headers { .. }));
                        let Err(Error::Protocol(status)) = stream.recv(Bytes).await else { panic!("stream"); };
                        assert_eq!(status.code(), Code::Unavailable);
                        let Error::Protocol(status) = first.recv_raw().await.err().expect("connection error rejects accepted range") else { panic!("protocol"); };
                        assert_eq!(status.code(), Code::Unavailable);
                    }
                })).expect("native GOAWAY completion");
            }).expect("runtime");
    }
}

#[test]
fn sparse_disconnect() {
    use common::grpc::native::{CANCELLATION_RESPONSES, SIBLING_PREFIX};
    use dope::manifold::client::close;
    use sark_h2::frame::Ack;

    let listener = Listener::bind(([127, 0, 0, 1], 0).into()).expect("native peer");
    let input = Input::try_new(1, 1, 3, 16, 4).expect("three messages, four bytes");
    let limits = Limits::try_new(5, 2, input, Default::default()).expect("five slots");
    clients::Plan::new(listener.local_addr(), limits, 5).expect("plan")
        .enter_peer(listener, |cause| cause.eliminate(), |app, client, listener| {
            TEST.try_run(app, dope_fiber::fiber!('_ => async move {
                client.wait_active().await.expect("active");
                let mut peer = Peer::accept(listener, DEFAULT_SETTINGS).await;
                let metadata = Metadata::new();
                let mut codec = Bytes;
                for disconnect in [true, false] {
                    let first = client.poll_unary(b"/proof/First", None, &metadata, &mut codec, &[]).await.expect("first");
                    let second = client.poll_unary(b"/proof/Second", None, &metadata, &mut codec, &[]).await.expect("second");
                    let mut middle = client.poll_unary(b"/proof/Middle", None, &metadata, &mut codec, &[]).await.expect("middle");
                    let last = client.poll_unary(b"/proof/Last", None, &metadata, &mut codec, &[]).await.expect("last");
                    while !peer.next(|frame| matches!(frame,
                        Payload::Headers(head) if head.stream_id().into_u32() == 7,
                    )).await {}
                    peer.write(CANCELLATION_RESPONSES).await;
                    let response = middle.recv_raw().await.expect("full response budget")
                        .into_decoded(&mut codec).expect("middle payload");
                    assert!(response.matches(b"ok"));
                    drop(response);
                    if !disconnect {
                        break;
                    }
                    peer.write(SIBLING_PREFIX).await;
                    while !peer.next(|frame| matches!(frame,
                        Payload::Ping(ping) if ping.ack == Ack::Complete && ping.opaque == *b"siblings",
                    )).await {}
                    drop(peer);
                    peer = Peer::accept(listener, DEFAULT_SETTINGS).await;
                    for mut call in [first, second, last] {
                        assert!(matches!(call.recv_raw().await, Err(Error::Disconnected(close::Reason::Remote))));
                    }
                }
            })).expect("sparse disconnect and reconnect");
        }).expect("runtime");
}
