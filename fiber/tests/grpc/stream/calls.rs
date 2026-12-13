use crate::common::Probe as _;
use crate::common::support::grpc::{
    clients,
    codec::Matches as _,
    messages::{Observed, Probe},
    native::{DEFAULT_SETTINGS, Peer},
};
use dope::core::io::socket::Listener;
use dope_test::turn::TEST;
use sark_fiber::exec::Task;
use sark_grpc::{
    Code,
    client::{
        config::{Input, Limits, Output},
        manifold::Error,
        receive::Decoded,
    },
    encode::Bytes,
    metadata::Metadata,
};
use sark_h2::frame::payload::Payload;
use std::cell::Cell;

#[test]
fn shares_event_slab() {
    let listener = Listener::bind(([127, 0, 0, 1], 0).into()).expect("native peer");
    let limits = Limits::try_new(
        2,
        1,
        Input::try_new(1, 1, 1, 8, 1).expect("one event and byte"),
        Output::try_new(1).expect("one request owner"),
    )
    .expect("two call slots");
    clients::Plan::new(listener.local_addr(), limits, 2).expect("plan")
        .enter_peer(listener, |cause| cause.eliminate(), |app, client, listener| {
            TEST.try_run(app, dope_fiber::fiber!('_ => async move {
                Task(client.wait_active()).await.expect("active");
                let mut peer = Peer::accept(listener, DEFAULT_SETTINGS).await;
                let metadata = Metadata::new();
                let (first_send, mut first) = Task(client.open_bidi(b"/proof/First", None, &metadata))
                    .await.expect("first call").split().expect("first authority");
                let (mut send, mut second) = Task(client.open_bidi(b"/proof/Second", None, &metadata))
                    .await.expect("second call").split().expect("second authority");
                while !peer.next(|frame| matches!(frame, Payload::Headers(head) if head.stream_id().into_u32() == 3)).await {}
                peer.write(b"\
                    \0\0\x14\x01\x04\0\0\0\x03\x88\x0f\x10\x10application/grpc\
                    \0\0\x0f\x01\x05\0\0\0\x03\0\x0bgrpc-status\x010\
                    \0\0\x14\x01\x04\0\0\0\x01\x88\x0f\x10\x10application/grpc\
                    \0\0\x06\0\0\0\0\0\x01\0\0\0\0\x01a\
                    \0\0\x0f\x01\x05\0\0\0\x01\0\x0bgrpc-status\x010").await;
                assert!(matches!(&*Task(second.recv(Bytes)).await.expect("second response head"), Decoded::Headers { .. }));

                let mut input = Probe { encodes: Cell::new(0), bytes: vec![b'x'; 2] };
                let failed = Task(send.send(Observed, &input)).await.err().expect("encoded message exceeds byte limit");
                assert!(matches!(failed, Error::Protocol(status) if status.code() == Code::ResourceExhausted));
                assert_eq!(input.encodes.get(), 1);
                input.bytes.pop();
                Task(send.send(Observed, &input)).await.expect("same owner after rejected encode");
                assert_eq!(input.encodes.get(), 2);
                Task(send).await.expect("remote completion preserves local half-close before terminal consumption");

                assert!(TEST.poll_once(Task(first.recv(Bytes))).await.is_none(), "the full slab cannot yield another call's event");
                let terminal = Task(second.recv(Bytes)).await.expect("second terminal");
                assert!(matches!(&*terminal, Decoded::Trailers { status } if status.code() == Code::Ok));
                drop(terminal);
                drop(second);
                assert!(matches!(&*Task(first.recv(Bytes)).await.expect("first head"), Decoded::Headers { .. }));
                let message = Task(first.recv(Bytes)).await.expect("first message");
                assert!(matches!(&*message, Decoded::Message { message } if message.matches(b"a")));
                drop(message);
                let terminal = Task(first.recv(Bytes)).await.expect("first terminal");
                assert!(matches!(&*terminal, Decoded::Trailers { status } if status.code() == Code::Ok));
                drop(terminal);
                drop(first);
                drop(first_send);
                drop(Task(client.open_bidi(b"/proof/Reused", None, &metadata)).await.expect("returned native claims"));
            })).expect("native event isolation and half-close");
        }).expect("runtime");
}
