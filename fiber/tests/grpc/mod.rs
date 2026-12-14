mod client;
mod deadline;
mod errors;
mod finish;
mod output;
mod stream;

use crate::common::support::grpc::wire::Peer;
use sark_core::http::field::metadata::block;

#[test]
fn routes_mixed_media() {
    use sark_core::manifold::stream::Boundary;
    use sark_core::{
        http::field::{self, Entry, Pseudo, Value, metadata::section::rules::RetainRaw},
        literal,
    };
    use sark_grpc::protocol::section::{Destination, PREFIX};
    use sark_h2::conn::{event::Event, machine::Connection};

    let [_, scheme, path, host, grpc, te] = Peer::try_headers(b"/svc/M").expect("request fields");
    let method = Entry::pseudo(Pseudo::Method, literal!(Value::try_bytes(b"GET")));
    let http = Entry::new(
        literal!(field::Lower::try_bytes(b"content-type")),
        literal!(Value::try_bytes(b"application/grpcweb")),
    );
    let mut client = Connection::<block::Response>::try_new().expect("client");
    let mut server =
        Connection::<block::Plan, RetainRaw<PREFIX, Destination>>::try_new().expect("server");
    for (first, last, selected) in [
        (http, grpc, Destination::Grpc { first: false }),
        (grpc, http, Destination::Grpc { first: true }),
        (http, http, Destination::Http),
    ] {
        client
            .egress()
            .request([method, scheme, path, host, first, te, last], Boundary::End)
            .expect("send request");
        while client.protocol().queued() != 0 {
            let (left, right) = client.protocol().output();
            let count = left.len() + right.len();
            for bytes in [left, right].into_iter().flat_map(|part| part.chunks(7)) {
                let _ = server.ingress().ingest(bytes).expect("receive fragment");
            }
            client.consume(count);
        }
        loop {
            while !server.has_event() {
                assert!(
                    server
                        .ingress()
                        .resume()
                        .expect("receive headers")
                        .is_ready()
                );
            }
            let event = server.next_event().expect("published event");
            if let Event::Head { head, .. } = event.get() {
                assert_eq!(*head.selection(), selected);
                event.discard();
                break;
            }
            event.discard();
        }
    }
}
