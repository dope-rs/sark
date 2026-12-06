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
    client::{config::Limits, manifold::Error},
    details::{Diagnostic, Fault},
    metadata::Metadata,
};
use sark_h2::frame::payload::Payload;

#[test]
fn terminal_status_priority() {
    let wires: [&[u8]; 6] = [
        b"\0\0*\x01\x04\0\0\0\x01\0\x07:status\x03103\0\x0ax-meta-bin\x01!\0\x0bgrpc-status\x010\0\0\x14\x01\x04\0\0\0\x01\x88\x0f\x10\x10application/grpc\0\0\x06\0\0\0\0\0\x01\0\0\0\0\x01x\0\0\x0f\x01\x05\0\0\0\x01\0\x0bgrpc-status\x010\0\0\x14\x01\x04\0\0\0\x03\x88\x0f\x10\x10application/grpc\0\0\x06\0\0\0\0\0\x03\0\0\0\0\x01x\0\0\x0f\x01\x05\0\0\0\x03\0\x0bgrpc-status\x010",
        b"\0\0%\x01\x04\0\0\0\x01\0\x07:status\x03503\0\x0ccontent-type\x09text/html\0\0\x14\0\x01\0\0\0\x01<h1>unavailable</h1>\0\0\x14\x01\x04\0\0\0\x03\x88\x0f\x10\x10application/grpc\0\0\x06\0\0\0\0\0\x03\0\0\0\0\x01x\0\0\x0f\x01\x05\0\0\0\x03\0\x0bgrpc-status\x010",
        b"\0\0(\x01\x05\0\0\0\x01\x88\0\x0ccontent-type\x09text/html\0\x0bgrpc-status\x010\0\0\x14\x01\x04\0\0\0\x03\x88\x0f\x10\x10application/grpc\0\0\x06\0\0\0\0\0\x03\0\0\0\0\x01x\0\0\x0f\x01\x05\0\0\0\x03\0\x0bgrpc-status\x010",
        b"\0\0,\x01\x04\0\0\0\x01\0\x07:status\x03503\0\x0ccontent-type\x10application/grpc\0\0\x06\0\0\0\0\0\x01\0\0\0\0\x01x\0\0\x0f\x01\x05\0\0\0\x01\0\x0bgrpc-status\x010\0\0\x14\x01\x04\0\0\0\x03\x88\x0f\x10\x10application/grpc\0\0\x06\0\0\0\0\0\x03\0\0\0\0\x01x\0\0\x0f\x01\x05\0\0\0\x03\0\x0bgrpc-status\x010",
        b"\0\0h\x01\x05\0\0\0\x01\x88\0\x0ccontent-type\x16application/grpc+proto\0\x0ax-terminal\x05owned\0\x0bgrpc-status\x013\0\x0cgrpc-message\x12terminal%20failure\0\0\x14\x01\x04\0\0\0\x03\x88\x0f\x10\x10application/grpc\0\0\x06\0\0\0\0\0\x03\0\0\0\0\x01x\0\0\x0f\x01\x05\0\0\0\x03\0\x0bgrpc-status\x010",
        b"\0\0%\x01\x04\0\0\0\x01\0\x07:status\x03503\0\x0ccontent-type\x09text/html\0\0\x14\0\0\0\0\0\x01<h1>unavailable</h1>\0\0\x0f\x01\x05\0\0\0\x01\0\x0bgrpc-status\x010\0\0\x14\x01\x04\0\0\0\x03\x88\x0f\x10\x10application/grpc\0\0\x06\0\0\0\0\0\x03\0\0\0\0\x01x\0\0\x0f\x01\x05\0\0\0\x03\0\x0bgrpc-status\x010",
    ];
    for (case, wire) in wires.into_iter().enumerate() {
        let listener = Listener::bind(([127, 0, 0, 1], 0).into()).expect("native peer");
        let limits = Limits::default().try_calls(2).expect("two calls");
        let mut retired = clients::Shutdown(None);
        clients::Plan::new(listener.local_addr(), limits, 2).expect("plan")
            .enter_peer(listener, |cause| cause.eliminate(), |app, client, listener| {
                TEST.try_run(app, dope_fiber::fiber!('_ => async move {
                    client.wait_active().await.expect("active");
                    let mut peer = Peer::accept(listener, DEFAULT_SETTINGS).await;
                    let metadata = Metadata::new();
                    let request = Vec::new();
                    let mut codec = Bytes;
                    let mut call = client.poll_unary(b"/proof/Status", None, &metadata, &mut codec, &request).await.expect("call");
                    let mut sibling = client.poll_unary(b"/proof/Sibling", None, &metadata, &mut codec, &request).await.expect("sibling");
                    while !peer.next(|frame| matches!(frame, Payload::Headers(head) if head.stream_id().into_u32() == 3)).await {}
                    peer.write(wire).await;
                    let result = call.recv_raw().await;
                    if case == 2 {
                        let Error::Protocol(status) = result.err().expect("invalid success media") else { panic!("protocol"); };
                        assert_eq!(status.code(), Code::Unknown);
                        assert!(matches!(Diagnostic::from(&status), Diagnostic::SectionStored(Fault::ContentType)));
                    } else {
                        let result = result.expect("terminal status");
                        match case {
                            0 | 3 => {
                                assert_eq!(result.status.code(), Code::Ok);
                                assert_eq!(result.metadata.values(b"x-meta-bin").next(), None);
                                let frame = result.into_payload().expect("native body");
                                let mut cursor = frame.cursor();
                                assert_eq!(cursor.remaining(), 1);
                                assert_eq!(cursor.get_u8(), b'x');
                            }
                            1 => {
                                assert_eq!(result.status.code(), Code::Unavailable);
                                assert!(matches!(Diagnostic::from(&result.status), Diagnostic::HttpStatus(code) if code.as_u16() == 503));
                                assert!(result.message.is_none(), "HTTP body is drained");
                            }
                            4 => {
                                assert!(result.metadata.is_empty());
                                assert!(result.message.is_none());
                                assert_eq!(result.status.code(), Code::InvalidArgument);
                                assert_eq!(result.status.message(), Some("terminal failure"));
                                assert_eq!(result.status.metadata().values(b"x-terminal").next(), Some(b"owned".as_slice()));
                            }
                            5 => {
                                assert_eq!(result.status.code(), Code::Ok);
                                assert!(result.message.is_none(), "status override does not retain an HTTP body");
                            }
                            _ => unreachable!("case"),
                        }
                    }
                    let result = sibling.recv_raw().await.expect("sibling completion").into_payload().expect("sibling body");
                    let mut cursor = result.cursor();
                    assert_eq!(cursor.remaining(), 1);
                    assert_eq!(cursor.get_u8(), b'x');
                })).expect("native status priority");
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
