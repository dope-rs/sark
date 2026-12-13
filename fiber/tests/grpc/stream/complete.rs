use crate::common::Probe as _;
use crate::common::support::grpc::{
    clients,
    codec::Matches as _,
    native::{DEFAULT_SETTINGS, Peer},
};
use dope::core::io::socket::Listener;
use dope_test::turn::TEST;
use sark_fiber::exec::Task;
use sark_grpc::{
    Code,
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
fn terminal_event_pressure() {
    let listener = Listener::bind(([127, 0, 0, 1], 0).into()).expect("native peer");
    let input = Input::try_new(1, 1, 1, 1, 1).expect("one event, message, segment and byte");
    let limits =
        Limits::try_new(1, Limits::default().bytes(), input, Default::default()).expect("one call");
    clients::Plan::new(listener.local_addr(), limits, 1).expect("plan")
        .enter_peer(listener, |cause| cause.eliminate(), |app, client, listener| {
            TEST.try_run(app, dope_fiber::fiber!('_ => async move {
                Task(client.wait_active()).await.expect("active");
                let mut peer = Peer::accept(listener, DEFAULT_SETTINGS).await;
                let metadata = Metadata::new();
                let request = [];
                let mut response = Task(client.stream(b"/proof/Stream", None, &metadata, Bytes, &request)).await.expect("stream");
                while !peer.next(|frame| matches!(frame, Payload::Headers(_))).await {}
                peer.write(b"\0\0\x14\x01\x04\0\0\0\x01\x88\x0f\x10\x10application/grpc\0\0\x06\0\0\0\0\0\x01\0\0\0\0\x01x").await;
                assert!(matches!(&*Task(response.recv(Bytes)).await.expect("header"), Decoded::Headers { .. }));
                let event = Task(response.recv(Bytes)).await.expect("message");
                assert!(matches!(&*event, Decoded::Message { message } if message.matches(b"x")));
                drop(event);
                peer.write(b"\0\0\x06\0\x01\0\0\0\x01\0\0\0\0\x01y").await;
                let event = Task(response.recv(Bytes)).await.expect("same bounded owner after first release");
                assert!(matches!(&*event, Decoded::Message { message } if message.matches(b"y")));
                drop(event);
                let Err(Error::Protocol(status)) = Task(response.recv(Bytes)).await else { panic!("terminal"); };
                assert_eq!(status.code(), Code::Unknown);
                assert!(matches!(Diagnostic::from(&status), Diagnostic::HttpStatus(code) if code.as_u16() == 200));
                drop(status);
                drop(response);
                drop(Task(client.open_bidi(b"/proof/Next", None, &metadata)).await.expect("terminal retires call"));
            })).expect("native terminal sequence");
        }).expect("runtime");
}
