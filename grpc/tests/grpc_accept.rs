pub mod common;

use std::ops::ControlFlow;

use common::{
    codec::Bytes,
    grpc::{
        session::{SumReply, SumRequest},
        settings::Settings,
        wire::Peer,
    },
};
use dope::manifold::network::listener::handler::failures;
use dope_test::harness::server::Pair;
use o3::alloc;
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
        runtime::state,
    },
};
use sark_h2::{
    conn::{config::Config, event::Event},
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
fn lease_extent() -> Result<(), state::Error> {
    use common::grpc::session::App;
    use dope::core::driver::route::KeyTag;
    use o3::depot::capacity::Count;
    use sark_h2::server::app;
    use state::Error;
    use std::num::NonZeroU32;

    let limits = Limits::default().try_calls(1).expect("one stream");
    let bank = &Bank::<App>::try_new(NonZeroU32::MIN, limits).map_err(Error::Storage)?;
    let state = <&Bank<App> as app::raw::Spec<'_, KeyTag<0>>>::state;
    let one = app::Capacity::new(Count::new(1), 0);
    let two = app::Capacity::new(Count::new(2), 0);
    std::assert_matches!(
        state(&bank, two, &()).err(),
        Some(Error::Extent { requested, capacity: 1 }) if requested == two.streams()
    );
    {
        let _lease = state(&bank, one, &())?;
        std::assert_matches!(
            state(&bank, two, &()).err(),
            Some(Error::Connections { capacity }) if capacity.get() == 1
        );
    }
    let _reused = state(&bank, one, &())?;
    Ok(())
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
            let retired = settings.try_serve(&bank, context, listener, failures::Close, |native| {
                    assert!(matches!(&native, Ok(Ok(Ok(Ok(()))))), "{native:?}");
                }).expect("server runtime");
            assert!(retired.is_empty(), "unexpected server retirement: {retired:?}");
            Ok::<_, alloc::Error>(())
        },
        |address| {
            let mut peer = Peer::try_config(address, Config::default()).expect("native peer");
            let path = b"/benchmark.BenchmarkService/GetSum";
            let first = peer.client.streams().headers()
                .request(Peer::try_headers(path).expect("headers"), Boundary::More).expect("first call");
            let second = peer.client.streams().headers()
                .request(Peer::try_headers(path).expect("headers"), Boundary::More).expect("second call");
            peer.try_flush().expect("both requests before peer settings");
            let mut refused = false;
            while !refused {
                peer.try_read().expect("capacity response");
                while let Some(item) = peer.client.next() {
                    if let Event::StreamReset { stream_id: id, error, .. } = item.get() {
                        assert_eq!(id.id(), second);
                        assert_eq!(*error, ErrorCode::RefusedStream);
                        refused = true;
                    }
                    item.discard();
                }
                peer.try_flush().expect("control output");
            }
            assert_eq!(peer.client.status().peer().max_concurrent_streams, Some(1));

            let message = SumRequest { a: 1, b: 2 }.encode_to_vec();
            let mut request = Vec::new();
            Bytes::try_frame(Compression::Plain, &message, &mut request).expect("request frame");
            assert!(matches!(
                peer.client.streams().try_send(first, &request, Boundary::End).expect("complete first request"),
                ControlFlow::Continue(written) if written == request.len()
            ));
            peer.try_flush().expect("first request body");
            let mut wire = Vec::new();
            let status = 'complete: loop {
                peer.try_read().expect("accepted call response");
                while let Some(item) = peer.client.next() {
                    let status = 'event: {
                        let fields = match item.get() {
                            Event::Data { stream_id: id, data, .. } if id.id() == first => {
                                for bytes in data.chunks() { wire.extend_from_slice(bytes); }
                                break 'event None;
                            }
                            Event::Head { stream_id: id, head, boundary: Boundary::End }
                                if id.id() == first => head.fields(),
                            Event::Trailers { stream_id: id, head, boundary: Boundary::End }
                                if id.id() == first => head.fields(),
                            Event::StreamReset { stream_id: id, error, .. } => {
                                assert_ne!(id.id(), first, "accepted call reset: {error:?}");
                                break 'event None;
                            }
                            _ => break 'event None,
                        };
                        Some(Status::from_fields(fields).expect("status"))
                    };
                    item.discard();
                    if let Some(status) = status {
                        break 'complete status;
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
