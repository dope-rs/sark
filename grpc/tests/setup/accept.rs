use crate::common;

use common::{
    codec::Frames as _,
    grpc::{
        session::{SumReply, SumRequest},
        settings::Settings,
        wire::{Peer, deadline::Response},
    },
};
use dope_test::{alloc::Tracker, harness::server::Pair};
use prost::Message as _;
use sark_core::manifold::stream::Boundary;
use sark_grpc::{
    Code,
    message::{self, Compression},
    server::{Bank, config::Limits, runtime::state},
};
use sark_h2::{
    conn::{config::Config, event::Event},
    frame::numbers::ErrorCode,
};

#[test]
fn lease_extent() -> Result<(), state::Error> {
    use common::grpc::session::App;
    use dope::core::driver::route::KeyTag;
    use o3::{
        alloc,
        depot::{heap, map::Plan},
    };
    use sark_h2::server::app;
    use state::Error;
    use std::num::NonZeroU32;

    let defaults = Limits::default();
    let limits = Limits::try_new(1, defaults.bytes(), defaults.input(), defaults.output())
        .expect("one stream");
    let bank = &Bank::<App>::try_new(NonZeroU32::MIN, limits).map_err(Error::Storage)?;
    let state = <&Bank<App> as app::Spec<'_, KeyTag<0>>>::state;
    let one = app::Capacity::new(Plan::fixed::<1>(), 0);
    let two = app::Capacity::new(Plan::fixed::<2>(), 0);
    std::assert_matches!(
        state(&bank, two, &()).err(),
        Some(Error::Extent { requested, capacity: 1 }) if requested == two.streams().capacity()
    );
    let admit = || state(&bank, one, &());
    std::assert_matches!(
        Tracker::fail_after(0, admit).err(),
        Some(Error::Storage(alloc::Error::Exhausted))
    );
    std::assert_matches!(
        Tracker::fail_after(1, admit).err(),
        Some(Error::Deadlines(heap::Error::Allocation { capacity, .. }))
            if capacity == one.streams().capacity()
    );
    {
        let (lease, allocs) = Tracker::count(admit);
        let _lease = lease?;
        assert_eq!(allocs, 2);
        std::assert_matches!(
            state(&bank, two, &()).err(),
            Some(Error::Connections { capacity }) if capacity.get() == 1
        );
    }
    let _reused = admit()?;
    Ok(())
}

#[test]
fn accept_capacity() {
    let pair = Pair::bind().expect("capacity server");
    let message = SumRequest { a: 1, b: 2 }.encode_to_vec();
    let limits = Limits::try_new(1, message.len(), Default::default(), Default::default())
        .expect("one call with exact request size");
    let settings = Settings::new(pair.addr(), limits);
    pair.check(
        move |context, listener| settings.try_serve(context, listener, ()),
        |address| {
            let mut peer = Peer::try_config(address, Config::default()).expect("native peer");
            let path = b"/benchmark.BenchmarkService/GetSum";
            let headers = Peer::try_headers(path).expect("headers");
            let [first, second] = ["first call", "second call"].map(|call| {
                peer.client
                    .egress()
                    .request(headers.as_slice(), Boundary::More)
                    .expect(call)
            });
            peer.try_flush()
                .expect("both requests before peer settings");
            let mut refused = false;
            while !refused {
                peer.try_read().expect("capacity response");
                while let Some(item) = peer.client.next_event() {
                    if let Event::StreamReset {
                        stream_id: id,
                        error,
                        ..
                    } = item.get()
                    {
                        assert_eq!(id.id(), second);
                        assert_eq!(*error, ErrorCode::RefusedStream);
                        refused = true;
                    }
                    item.discard();
                }
                peer.try_flush().expect("control output");
            }
            assert_eq!(peer.client.state().peer().max_concurrent_streams, Some(1));

            let mut request = Vec::new();
            request
                .try_frame(Compression::Plain, &message)
                .expect("request frame");
            peer.try_send(first, &request, Boundary::End)
                .expect("complete first request");
            let reply = Response::try_read(&mut peer, first, None).expect("accepted call response");
            assert_eq!(reply.reset, None);
            assert_eq!(reply.code, Some(Code::Ok));
            let messages = reply.body.try_messages().expect("response frame");
            assert_eq!(messages.len(), 1);
            assert_eq!(
                SumReply::decode(messages[0])
                    .expect("typed response")
                    .result,
                3
            );

            let stream = peer
                .client
                .egress()
                .request(headers.as_slice(), Boundary::More)
                .expect("next call");
            let prefix = message::Frame::try_header(Compression::Plain, message.len() + 1)
                .expect("oversized message prefix");
            peer.try_send(stream, &prefix, Boundary::More)
                .expect("prefix only");
            let reply = Response::try_read(&mut peer, stream, None).expect("reject before body");
            assert_eq!(reply.code, Some(Code::ResourceExhausted));
            assert_eq!(reply.reset, None);
            assert!(reply.body.is_empty());
            peer.try_send(stream, &[], Boundary::End)
                .expect("finish rejected input");
            let reply = Response::try_reuse(&mut peer, path, &[&message]).expect("reuse only slot");
            assert_eq!(reply.code, Some(Code::Ok));
            assert_eq!(reply.body.try_messages().expect("messages"), messages);
        },
        |result| result.expect("gRPC server"),
    )
    .expect("native admission capacity");
}
