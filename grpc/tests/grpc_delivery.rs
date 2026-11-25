pub mod common;

use std::iter;

use sark_core::manifold::stream::Boundary;
use sark_grpc::{
    Code,
    client::{
        config::Limits,
        session::Session,
    },
    metadata::Metadata,
    protocol::section,
};
use sark_h2::{
    ServerRole, client,
    conn::{event::Event, machine::Connection},
};
use common::headers;

#[test]
fn owns_terminal_trailers() {
    Session::with(
        client::Plan::<section::Plan>::new(Limits::default().calls())
            .expect("valid H2 client plan"),
        |mut client| {
            let call = client
                .start_raw(b"/svc/Method", None, &Metadata::new(), b"request")
                .expect("unary call capacity");
            let mut server = Connection::<ServerRole>::try_new().expect("server connection");
            server
                .ingress()
                .ingest(client.outbound())
                .expect("client request frame");
            let id = iter::from_fn(|| server.ingress().poll_event())
                .find_map(|event| match event {
                    Event::Headers { stream_id: id, .. } => Some(id.id()),
                    _ => None,
                })
                .expect("request stream id");

            let fields = [
                headers::status(b"200"),
                headers::field(b"content-type", b"application/grpc+proto"),
                headers::field(b"x-terminal", b"owned"),
                headers::field(b"grpc-status", b"3"),
                headers::field(b"grpc-message", b"terminal%20failure"),
            ];
            server
                .streams()
                .headers()
                .respond(id, &fields, Boundary::End)
                .expect("terminal headers fit server stream");

            client
                .ingest(server.output().first())
                .expect("client accepts terminal frame");
            let result = client
                .poll(&call)
                .expect("unary terminal response remains valid")
                .expect("unary terminal response is complete");
            assert!(result.metadata.is_empty());
            assert!(result.message.is_none());
            assert_eq!(result.status.code(), Code::InvalidArgument);
            assert_eq!(result.status.message(), Some("terminal failure"));
            assert_eq!(
                result.status.metadata().values(b"x-terminal").next(),
                Some(b"owned".as_slice())
            );
        },
    )
    .expect("client session completes");
}
