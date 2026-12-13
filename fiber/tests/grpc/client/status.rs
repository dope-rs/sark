use crate::common::Probe as _;
use crate::common::support::grpc::{
    clients,
    codec::Matches as _,
    native::{DEFAULT_SETTINGS, Outcome, Peer},
};
use dope::core::io::socket::Listener;
use dope_test::turn::TEST;
use sark_core::manifold::client::event::Reset;
use sark_fiber::exec::Task;
use sark_grpc::{
    Code, Reason,
    client::{
        config::{Input, Limits},
        manifold::Error,
    },
    details::{Diagnostic, Fault},
    encode::Bytes,
    message,
    metadata::Metadata,
};
use sark_h2::frame::payload::Payload;

#[test]
fn terminal_status_priority() {
    let wires: [(Outcome, &[u8]); 11] = [
        (Outcome::Payload, b"\0\0*\x01\x04\0\0\0\x01\0\x07:status\x03103\0\x0ax-meta-bin\x01!\0\x0bgrpc-status\x010\0\0\x14\x01\x04\0\0\0\x01\x88\x0f\x10\x10application/grpc\0\0\x06\0\0\0\0\0\x01\0\0\0\0\x01x\0\0\x0f\x01\x05\0\0\0\x01\0\x0bgrpc-status\x010\0\0\x14\x01\x04\0\0\0\x03\x88\x0f\x10\x10application/grpc\0\0\x06\0\0\0\0\0\x03\0\0\0\0\x01x\0\0\x0f\x01\x05\0\0\0\x03\0\x0bgrpc-status\x010"),
        (Outcome::Http, b"\0\0%\x01\x04\0\0\0\x01\0\x07:status\x03503\0\x0ccontent-type\x09text/html\0\0\x14\0\x01\0\0\0\x01<h1>unavailable</h1>\0\0\x14\x01\x04\0\0\0\x03\x88\x0f\x10\x10application/grpc\0\0\x06\0\0\0\0\0\x03\0\0\0\0\x01x\0\0\x0f\x01\x05\0\0\0\x03\0\x0bgrpc-status\x010"),
        (Outcome::Media, b"\0\0(\x01\x05\0\0\0\x01\x88\0\x0ccontent-type\x09text/html\0\x0bgrpc-status\x010\0\0\x14\x01\x04\0\0\0\x03\x88\x0f\x10\x10application/grpc\0\0\x06\0\0\0\0\0\x03\0\0\0\0\x01x\0\0\x0f\x01\x05\0\0\0\x03\0\x0bgrpc-status\x010"),
        (Outcome::Payload, b"\0\0,\x01\x04\0\0\0\x01\0\x07:status\x03503\0\x0ccontent-type\x10application/grpc\0\0\x06\0\0\0\0\0\x01\0\0\0\0\x01x\0\0\x0f\x01\x05\0\0\0\x01\0\x0bgrpc-status\x010\0\0\x14\x01\x04\0\0\0\x03\x88\x0f\x10\x10application/grpc\0\0\x06\0\0\0\0\0\x03\0\0\0\0\x01x\0\0\x0f\x01\x05\0\0\0\x03\0\x0bgrpc-status\x010"),
        (Outcome::Trailers, b"\0\0h\x01\x05\0\0\0\x01\x88\0\x0ccontent-type\x16application/grpc+proto\0\x0ax-terminal\x05owned\0\x0bgrpc-status\x013\0\x0cgrpc-message\x12terminal%20failure\0\0\x14\x01\x04\0\0\0\x03\x88\x0f\x10\x10application/grpc\0\0\x06\0\0\0\0\0\x03\0\0\0\0\x01x\0\0\x0f\x01\x05\0\0\0\x03\0\x0bgrpc-status\x010"),
        (Outcome::Override, b"\0\0%\x01\x04\0\0\0\x01\0\x07:status\x03503\0\x0ccontent-type\x09text/html\0\0\x14\0\0\0\0\0\x01<h1>unavailable</h1>\0\0\x0f\x01\x05\0\0\0\x01\0\x0bgrpc-status\x010\0\0\x14\x01\x04\0\0\0\x03\x88\x0f\x10\x10application/grpc\0\0\x06\0\0\0\0\0\x03\0\0\0\0\x01x\0\0\x0f\x01\x05\0\0\0\x03\0\x0bgrpc-status\x010"),
        (Outcome::Status, b"\0\0#\x01\x05\0\0\0\x01\x88\x0f\x10\x10application/grpc\0\x0bgrpc-status\x01x\0\0\x14\x01\x04\0\0\0\x03\x88\x0f\x10\x10application/grpc\0\0\x06\0\0\0\0\0\x03\0\0\0\0\x01x\0\0\x0f\x01\x05\0\0\0\x03\0\x0bgrpc-status\x010"),
        (Outcome::Flag, b"\0\0\x14\x01\x04\0\0\0\x01\x88\x0f\x10\x10application/grpc\0\0\x0b\0\0\0\0\0\x01\0\0\0\0\x01x\x02\0\0\0\0\0\0\x14\x01\x04\0\0\0\x03\x88\x0f\x10\x10application/grpc\0\0\x06\0\0\0\0\0\x03\0\0\0\0\x01x\0\0\x0f\x01\x05\0\0\0\x03\0\x0bgrpc-status\x010"),
        (Outcome::Partial, b"\0\0\x14\x01\x04\0\0\0\x01\x88\x0f\x10\x10application/grpc\0\0\x03\0\x01\0\0\0\x01\0\0\0\0\0\x14\x01\x04\0\0\0\x03\x88\x0f\x10\x10application/grpc\0\0\x06\0\0\0\0\0\x03\0\0\0\0\x01x\0\0\x0f\x01\x05\0\0\0\x03\0\x0bgrpc-status\x010"),
        (Outcome::Reset, b"\0\0\x04\x03\0\0\0\0\x01\0\0\0\x0b\0\0\x14\x01\x04\0\0\0\x03\x88\x0f\x10\x10application/grpc\0\0\x06\0\0\0\0\0\x03\0\0\0\0\x01x\0\0\x0f\x01\x05\0\0\0\x03\0\x0bgrpc-status\x010"),
        (Outcome::Compression, b"\0\0\x14\x01\x04\0\0\0\x01\x88\x0f\x10\x10application/grpc\0\0\x06\0\0\0\0\0\x01\x01\0\0\0\x01x\0\0\x14\x01\x04\0\0\0\x03\x88\x0f\x10\x10application/grpc\0\0\x06\0\0\0\0\0\x03\0\0\0\0\x01x\0\0\x0f\x01\x05\0\0\0\x03\0\x0bgrpc-status\x010"),
    ];
    for (case, wire) in wires {
        let listener = Listener::bind(([127, 0, 0, 1], 0).into()).expect("native peer");
        let tight = matches!(
            case,
            Outcome::Status
                | Outcome::Flag
                | Outcome::Partial
                | Outcome::Reset
                | Outcome::Compression
        );
        let (path, bytes, input) = if tight {
            let input = Input::try_new(1, 1, 1, 8, 1).expect("one delivery and retained byte");
            (b"/proof/Victim", 1, input)
        } else {
            (
                b"/proof/Status",
                Limits::default().bytes(),
                Input::default(),
            )
        };
        let limits = Limits::try_new(2, bytes, input, Default::default()).expect("two calls");
        clients::Plan::new(listener.local_addr(), limits, 2).expect("plan")
            .enter_peer(listener, |cause| cause.eliminate(), |app, client, listener| {
                TEST.try_run(app, dope_fiber::fiber!('_ => async move {
                    Task(client.wait_active()).await.expect("active");
                    let mut peer = Peer::accept(listener, DEFAULT_SETTINGS).await;
                    let metadata = Metadata::new();
                    let mut call = Task(client.poll_unary(path, None, &metadata, &mut Bytes, &[])).await.expect("call");
                    let mut sibling = Task(client.poll_unary(b"/proof/Sibling", None, &metadata, &mut Bytes, &[])).await.expect("sibling");
                    while !peer.next(|frame| matches!(frame, Payload::Headers(head) if head.stream_id().into_u32() == 3)).await {}
                    peer.write(wire).await;
                    match (case, Task(call.recv_raw()).await) {
                        (Outcome::Payload, Ok(reply)) => {
                            assert_eq!(reply.status.code(), Code::Ok);
                            assert_eq!(reply.metadata.view().values(b"x-meta-bin").next(), None);
                            assert!(reply.into_decoded(&mut Bytes).expect("body").matches(b"x"));
                        }
                        (Outcome::Http, Ok(reply)) => {
                            assert_eq!(reply.status.code(), Code::Unavailable);
                            assert!(matches!(Diagnostic::from(&reply.status), Diagnostic::HttpStatus(code) if code.as_u16() == 503));
                            assert!(reply.message.is_none());
                        }
                        (Outcome::Trailers, Ok(reply)) => {
                            assert!(reply.metadata.view().entries().next().is_none());
                            assert!(reply.message.is_none());
                            assert_eq!(reply.status.code(), Code::InvalidArgument);
                            assert_eq!(reply.status.message(), Some("terminal failure"));
                            assert_eq!(reply.status.metadata().values(b"x-terminal").next(), Some(b"owned".as_slice()));
                        }
                        (Outcome::Override, Ok(reply)) => {
                            assert_eq!(reply.status.code(), Code::Ok);
                            assert!(reply.message.is_none());
                        }
                        (kind, Err(Error::Protocol(status))) => {
                            std::assert_matches!((kind, status.code(), Diagnostic::from(&status)),
                                (Outcome::Media, Code::Unknown, Diagnostic::SectionStored(Fault::ContentType))
                                | (Outcome::Status, Code::Internal, Diagnostic::SectionStored(Fault::GrpcStatus))
                                | (Outcome::Flag, Code::Internal, Diagnostic::Message(message::Error::BadCompressionFlag(2)))
                                | (Outcome::Partial, Code::Internal, Diagnostic::Message(message::Error::Incomplete))
                                | (Outcome::Reset, Code::ResourceExhausted, Diagnostic::Reset(Reset::ResourceExhausted))
                                | (Outcome::Compression, Code::Internal, Diagnostic::Local { code: Code::Internal, reason: Reason::Compression })
                            );
                        }
                        _ => panic!("terminal"),
                    }
                    if tight {
                        drop(call);
                    }
                    let reply = Task(sibling.recv_raw()).await.expect("sibling completion").into_decoded(&mut Bytes).expect("sibling body");
                    assert!(reply.matches(b"x"));
                    if tight {
                        drop(reply);
                        drop(Task(client.open_bidi(b"/proof/Reuse", None, &metadata)).await.expect("returned call slot"));
                    }
                })).expect("native status priority");
            }).expect("runtime");
    }
}
