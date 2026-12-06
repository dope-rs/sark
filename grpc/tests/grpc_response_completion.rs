pub mod common;

use common::{
    codec::Matches as _,
    grpc::{
        clients,
        native::{DEFAULT_SETTINGS, Peer},
    },
};
use dope::core::io::socket::Listener;
use dope_test::fibers::TEST;
use prost::bytes::Buf as _;
use sark_core::manifold::client::event::Reset;
use sark_grpc::{
    Code, Reason,
    client::{
        config::{Input, Limits},
        manifold::Error,
        receive::Decoded,
    },
    details::{Diagnostic, Fault},
    encode::Bytes,
    message,
    metadata::Metadata,
};
use sark_h2::frame::payload::Payload;

#[test]
fn bad_status_stays_local() {
    let wires: [&[u8]; 6] = [
        b"\0\0#\x01\x05\0\0\0\x01\x88\x0f\x10\x10application/grpc\0\x0bgrpc-status\x01x\0\0\x14\x01\x04\0\0\0\x03\x88\x0f\x10\x10application/grpc\0\0\x06\0\0\0\0\0\x03\0\0\0\0\x01x\0\0\x0f\x01\x05\0\0\0\x03\0\x0bgrpc-status\x010",
        b"\0\0\x14\x01\x04\0\0\0\x01\x88\x0f\x10\x10application/grpc\0\0\x0b\0\0\0\0\0\x01\0\0\0\0\x01x\x02\0\0\0\0\0\0\x14\x01\x04\0\0\0\x03\x88\x0f\x10\x10application/grpc\0\0\x06\0\0\0\0\0\x03\0\0\0\0\x01x\0\0\x0f\x01\x05\0\0\0\x03\0\x0bgrpc-status\x010",
        b"\0\0\x14\x01\x04\0\0\0\x01\x88\x0f\x10\x10application/grpc\0\0\x03\0\x01\0\0\0\x01\0\0\0\0\0\x14\x01\x04\0\0\0\x03\x88\x0f\x10\x10application/grpc\0\0\x06\0\0\0\0\0\x03\0\0\0\0\x01x\0\0\x0f\x01\x05\0\0\0\x03\0\x0bgrpc-status\x010",
        b"\0\0\x04\x03\0\0\0\0\x01\0\0\0\x0b\0\0\x14\x01\x04\0\0\0\x03\x88\x0f\x10\x10application/grpc\0\0\x06\0\0\0\0\0\x03\0\0\0\0\x01x\0\0\x0f\x01\x05\0\0\0\x03\0\x0bgrpc-status\x010",
        b"\0\0\x14\x01\x04\0\0\0\x01\x88\x0f\x10\x10application/grpc\0\0\x06\0\0\0\0\0\x01\x01\0\0\0\x01x\0\0\x14\x01\x04\0\0\0\x03\x88\x0f\x10\x10application/grpc\0\0\x06\0\0\0\0\0\x03\0\0\0\0\x01x\0\0\x0f\x01\x05\0\0\0\x03\0\x0bgrpc-status\x010",
        b"\0\0\x37\x01\x05\0\0\0\x01\x88\x0f\x10\x10application/grpc\0\x0dgrpc-encoding\x04gzip\0\x0bgrpc-status\x010\0\0\x14\x01\x04\0\0\0\x03\x88\x0f\x10\x10application/grpc\0\0\x06\0\0\0\0\0\x03\0\0\0\0\x01x\0\0\x0f\x01\x05\0\0\0\x03\0\x0bgrpc-status\x010",
    ];
    for (case, wire) in wires.into_iter().enumerate() {
        let listener = Listener::bind(([127, 0, 0, 1], 0).into()).expect("native peer");
        let limits = Limits::default()
            .try_calls(2)
            .expect("two calls")
            .try_bytes(1)
            .expect("message")
            .try_input(Input::try_new(1, 1, 1, 8, 1).expect("one delivery and retained byte"))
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
                    let mut victim = client.poll_unary(b"/proof/Victim", None, &metadata, &mut codec, &request)
                        .await.expect("victim");
                    let mut sibling = client.poll_unary(b"/proof/Sibling", None, &metadata, &mut codec, &request)
                        .await.expect("sibling");
                    while !peer.next(|frame| matches!(frame, Payload::Headers(head) if head.stream_id().into_u32() == 3)).await {}
                    peer.write(wire).await;
                    let Error::Protocol(status) = victim.recv_raw().await.err().expect("call-local error") else {
                        panic!("protocol failure");
                    };
                    match case {
                        0 => {
                            assert_eq!(status.code(), Code::Internal);
                            assert!(matches!(Diagnostic::from(&status), Diagnostic::SectionStored(Fault::GrpcStatus)));
                        }
                        1 => {
                            assert_eq!(status.code(), Code::Internal);
                            assert!(matches!(Diagnostic::from(&status), Diagnostic::Message(message::Error::BadCompressionFlag(2))));
                        }
                        2 => {
                            assert_eq!(status.code(), Code::Internal);
                            assert!(matches!(Diagnostic::from(&status), Diagnostic::Message(message::Error::Incomplete)));
                        }
                        3 => {
                            assert_eq!(status.code(), Code::ResourceExhausted);
                            assert!(matches!(Diagnostic::from(&status), Diagnostic::Reset(Reset::ResourceExhausted)));
                        }
                        4 => {
                            assert!(matches!(Diagnostic::from(&status), Diagnostic::Local {
                                code: Code::Internal, reason: Reason::Compression,
                            }));
                        }
                        _ => {
                            assert_eq!(case, 5);
                            assert_eq!(status.code(), Code::Internal);
                            assert!(matches!(Diagnostic::from(&status), Diagnostic::SectionStored(Fault::ResponseEncoding)));
                        }
                    }
                    drop(victim);
                    let response = sibling.recv_raw().await.expect("sibling progresses after failure")
                        .into_payload().expect("successful sibling");
                    let mut cursor = response.cursor();
                    assert_eq!(cursor.remaining(), 1);
                    assert_eq!(cursor.get_u8(), b'x');
                    drop(response);
                    let next = client.open_bidi(b"/proof/Reuse", None, &metadata).await.expect("returned call slot");
                    drop(next);
                })).expect("native local-error completion");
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

#[test]
fn terminal_event_pressure() {
    let listener = Listener::bind(([127, 0, 0, 1], 0).into()).expect("native peer");
    let limits = Limits::default()
        .try_calls(1)
        .expect("one call")
        .try_input(Input::try_new(1, 1, 1, 1, 1).expect("one event, message, segment and byte"))
        .expect("input");
    let mut retired = clients::Shutdown(None);
    clients::Plan::new(listener.local_addr(), limits, 1).expect("plan")
        .enter_peer(listener, |cause| cause.eliminate(), |app, client, listener| {
            TEST.try_run(app, dope_fiber::fiber!('_ => async move {
                client.wait_active().await.expect("active");
                let mut peer = Peer::accept(listener, DEFAULT_SETTINGS).await;
                let metadata = Metadata::new();
                let request = [];
                let mut response = client.stream(b"/proof/Stream", None, &metadata, Bytes, &request).await.expect("stream");
                while !peer.next(|frame| matches!(frame, Payload::Headers(_))).await {}
                peer.write(b"\0\0\x14\x01\x04\0\0\0\x01\x88\x0f\x10\x10application/grpc\0\0\x06\0\0\0\0\0\x01\0\0\0\0\x01x").await;
                assert!(matches!(&*response.recv(Bytes).await.expect("header"), Decoded::Headers { .. }));
                let event = response.recv(Bytes).await.expect("message");
                assert!(matches!(&*event, Decoded::Message { message } if message.matches(b"x")));
                drop(event);
                peer.write(b"\0\0\x06\0\x01\0\0\0\x01\0\0\0\0\x01y").await;
                let event = response.recv(Bytes).await.expect("same bounded owner after first release");
                assert!(matches!(&*event, Decoded::Message { message } if message.matches(b"y")));
                drop(event);
                let Err(Error::Protocol(status)) = response.recv(Bytes).await else { panic!("terminal"); };
                assert_eq!(status.code(), Code::Unknown);
                assert!(matches!(Diagnostic::from(&status), Diagnostic::HttpStatus(code) if code.as_u16() == 200));
                drop(status);
                drop(response);
                drop(client.open_bidi(b"/proof/Next", None, &metadata).await.expect("terminal retires call"));
            })).expect("native terminal sequence");
        }, &mut retired,
            |native| native.expect("native gRPC runtime"),
        ).expect("runtime");
    assert!(
        retired.0.is_none(),
        "unexpected client retirement: {:?}",
        retired.0
    );
}
