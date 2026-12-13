pub mod common;

use std::ops::ControlFlow;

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

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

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

    let limits = Limits::default().try_calls(1).expect("one stream");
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
    let limits = Limits::default()
        .try_calls(1)
        .expect("one call")
        .try_bytes(message.len())
        .expect("exact request size");
    let settings = Settings::new(pair.addr(), limits);
    pair.check(
        move |context, listener| settings.try_serve(context, listener, ()),
        |address| {
            let mut peer = Peer::try_config(address, Config::default()).expect("native peer");
            let path = b"/benchmark.BenchmarkService/GetSum";
            let first = peer.client.egress()
                .request(Peer::try_headers(path).expect("headers"), Boundary::More).expect("first call");
            let second = peer.client.egress()
                .request(Peer::try_headers(path).expect("headers"), Boundary::More).expect("second call");
            peer.try_flush().expect("both requests before peer settings");
            let mut refused = false;
            while !refused {
                peer.try_read().expect("capacity response");
                while let Some(item) = peer.client.next_event() {
                    if let Event::StreamReset { stream_id: id, error, .. } = item.get() {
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
            request.try_frame(Compression::Plain, &message).expect("request frame");
            assert!(matches!(
                peer.client.egress().try_send(first, &request, Boundary::End).expect("complete first request"),
                ControlFlow::Continue(written) if written == request.len()
            ));
            let reply = Response::try_read(&mut peer, first, None).expect("accepted call response");
            assert_eq!(reply.reset, None);
            assert_eq!(reply.code, Some(Code::Ok));
            let messages = reply.body.try_messages().expect("response frame");
            assert_eq!(messages.len(), 1);
            assert_eq!(SumReply::decode(messages[0]).expect("typed response").result, 3);

            let stream = peer.client.egress()
                .request(Peer::try_headers(path).expect("headers"), Boundary::More)
                .expect("next call");
            let prefix = message::Frame::try_header(Compression::Plain, message.len() + 1)
                .expect("oversized message prefix");
            let sent = peer.client.egress().try_send(stream, &prefix, Boundary::More)
                .expect("prefix only");
            assert_eq!(sent, ControlFlow::Continue(prefix.len()));
            let reply = Response::try_read(&mut peer, stream, None).expect("reject before body");
            assert_eq!(reply.code, Some(Code::ResourceExhausted));
            assert_eq!(reply.reset, None);
            assert!(reply.body.is_empty());
            let end = peer.client.egress().try_send(stream, &[], Boundary::End)
                .expect("finish rejected input");
            assert_eq!(end, ControlFlow::Continue(0));
            let reply = Response::try_reuse(&mut peer, path, &[&message])
                .expect("reuse only slot");
            assert_eq!(reply.code, Some(Code::Ok));
            assert_eq!(reply.body.try_messages().expect("messages"), messages);
        },
        |result| result.expect("gRPC server"),
    ).expect("native admission capacity");
}
