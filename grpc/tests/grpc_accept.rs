pub mod common;

use common::{
    codec::Bytes,
    grpc::{
        session::{SumReply, SumRequest},
        settings::Settings,
        wire::Peer,
    },
};
use dope_test::harness::server::Pair;
use prost::Message as _;
use sark_core::manifold::stream::Boundary;
use sark_grpc::{
    Code, Status,
    message::{self, Compression},
    server::{
        Bank,
        config::{
            Input, Limits, Output,
            error::{Error, Field, Operation},
        },
    },
};
use sark_h2::{
    conn::{DataOutcome, config, event},
    frame::numbers::ErrorCode,
};

#[test]
fn invalid_limits() {
    let result = Limits::default().try_calls(0);
    std::assert_matches!(
        result.err().expect("zero call capacity"),
        Error::ZeroCapacity(Field::Calls)
    );

    let input = Input::default();
    let result = Input::try_new(input.messages(), 0, input.stream_bytes(), input.bytes());
    std::assert_matches!(
        result.err().expect("zero segment capacity"),
        Error::ZeroCapacity(Field::InputSegments)
    );

    let result = Output::try_new(Output::default().messages(), message::HEADER_LEN - 1);
    std::assert_matches!(
        result.err().expect("output cannot fit a message header"),
        Error::MinimumCapacity {
            field: Field::OutputWireBytes,
            actual,
            minimum,
        } if actual == message::HEADER_LEN - 1 && minimum == message::HEADER_LEN
    );

    let result = Output::try_new(0, message::HEADER_LEN);
    std::assert_matches!(
        result.err().expect("zero output message capacity"),
        Error::ZeroCapacity(Field::OutputMessages)
    );

    let input = Input::default();
    let result = Input::try_new(
        input.messages(),
        input.segments(),
        usize::MAX,
        input.bytes(),
    );
    std::assert_matches!(
        result.err().expect("stream wire capacity overflow"),
        Error::Overflow {
            field: Field::StreamWireBytes,
            operation: Operation::Add,
            left: usize::MAX,
            ..
        }
    );

    if let Some(bytes) = (u32::MAX as usize).checked_add(1) {
        let result = Limits::default().try_bytes(bytes);
        std::assert_matches!(
            result.err().expect("message exceeds the wire length range"),
            Error::MaximumCapacity {
                field: Field::MessageBytes,
                maximum,
                error,
            } if maximum == u32::MAX as usize && error.requested() == bytes
        );
    }
}

#[test]
fn accept_capacity() {
    let pair = Pair::bind().expect("capacity server");
    let settings = Settings::new(
        pair.addr(),
        Limits::default().try_calls(1).expect("one call"),
    );
    pair.run(
        move |context, listener| {
            let bank = Bank::try_new(settings.connections.count(), settings.limits)?;
            let retired = settings.try_serve_on(&bank, context, listener).expect("server runtime");
            assert!(retired.is_empty(), "unexpected server retirement: {retired:?}");
            Ok::<_, o3::alloc::Error>(())
        },
        |address| {
            let mut peer = Peer::try_config(address, config::Config::default()).expect("native peer");
            let path = b"/benchmark.BenchmarkService/GetSum";
            let first = peer.client.streams().headers()
                .request(Peer::try_headers(path).expect("headers"), Boundary::More).expect("first call");
            let second = peer.client.streams().headers()
                .request(Peer::try_headers(path).expect("headers"), Boundary::More).expect("second call");
            peer.try_flush().expect("both requests before peer settings");
            let mut refused = false;
            while !refused {
                peer.try_read().expect("capacity response");
                while let Some(item) = peer.client.ingress().poll_event() {
                    if let event::Event::StreamReset { stream_id, error, .. } = item {
                        assert_eq!(stream_id.id(), second);
                        assert_eq!(error, ErrorCode::RefusedStream);
                        refused = true;
                    }
                }
                peer.try_flush().expect("control output");
            }
            assert_eq!(peer.client.settings().peer().max_concurrent_streams, Some(1));

            let message = SumRequest { a: 1, b: 2 }.encode_to_vec();
            let mut request = Vec::new();
            Bytes::try_frame(Compression::Plain, &message, &mut request).expect("request frame");
            assert!(matches!(
                peer.client.streams().try_send(first, &request, Boundary::End).expect("complete first request"),
                DataOutcome::Sent(written) if written.get() == request.len()
            ));
            peer.try_flush().expect("first request body");
            let mut wire = Vec::new();
            let status = 'complete: loop {
                peer.try_read().expect("accepted call response");
                while let Some(item) = peer.client.ingress().poll_event() {
                    match item {
                        event::Event::Data { stream_id, data, .. } if stream_id.id() == first => {
                            for bytes in data.chunks() { wire.extend_from_slice(bytes); }
                        }
                        event::Event::Head { stream_id, head, boundary: Boundary::End }
                        | event::Event::Trailers { stream_id, head, boundary: Boundary::End }
                            if stream_id.id() == first =>
                        {
                            break 'complete Status::from_fields(&head.into_parts().0).expect("status");
                        }
                        event::Event::StreamReset { stream_id, error, .. } => {
                            assert_ne!(stream_id.id(), first, "accepted call reset: {error:?}");
                        }
                        _ => {}
                    }
                }
                peer.try_flush().expect("response credit");
            };
            assert_eq!(status.code(), Code::Ok);
            let messages = Bytes::try_messages(&wire).expect("response frame");
            assert_eq!(messages.len(), 1);
            assert_eq!(SumReply::decode(messages[0].as_slice()).expect("typed response").result, 3);
        },
    ).expect("native admission capacity");
}
