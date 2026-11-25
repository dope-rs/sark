use o3::depot::arena::slab::key;
use sark_grpc::Code;

use crate::common::grpc::wire::transfer;
pub mod common;

use sark_core::manifold::stream::Boundary;
use sark_grpc::{
    client::{
        session::Session,
    },
    details::{Action, Claim, Diagnostic},
    message::{Compression, Frame},
    metadata::Metadata,
    protocol::{response as fields, section},
};
use sark_h2::{
    ServerRole, client,
    conn::{DataOutcome, machine::Connection},
};
use sark_http::payload::response::status;

use crate::common::{
    codec::Bytes,
    grpc::call::calls::{Response, Settings},
};

#[test]
fn split_bidi_retires_claim() {
    let limits = Settings::new(Some(1), None, Some(1), None)
        .try_build()
        .expect("gRPC fixture limits");
    Session::<o3::buffer::storage::Shared>::with_limits(
        client::Plan::<section::Plan>::new(limits.calls()).expect("valid H2 client plan"),
        limits,
        |mut client| {
            let metadata = Metadata::new();
            let stream = client.open_bidi(b"/proof/Chat", None, &metadata)
                .expect("split bidi identity");
            let (send, response) = stream.split();
            client.cancel_half(send);
            assert!(
                client.poll_stream(&response).is_err(),
                "the response capability cannot remain pending after its request owner is retired"
            );
            let next = client.open_bidi(b"/proof/Chat", None, &metadata)
                .expect("retirement returns the exact response and call capacity");
            client.cancel_bidi(next);
        },
    )
    .expect("one-call split-bidi client");
}

#[test]
fn missing_status_retires() {
    let limits = Settings::new(Some(1), Some(1), None, Some(1))
        .try_build()
        .expect("gRPC fixture limits");
    Session::<o3::buffer::storage::Shared>::with_limits(
        client::Plan::<section::Plan>::new(limits.calls()).expect("valid H2 client plan"),
        limits,
        |mut client| {
            let mut server = Connection::<ServerRole>::try_new().expect("valid H2 server plan");
            let metadata = Metadata::new();
            let request = b"request".to_vec();
            let call = client.try_start(b"/proof/Unary",
                None,
                &metadata,
                &mut Bytes,
                &request,
            )
            .into_result()
            .expect("unary request");
            let streams = transfer::try_request(&mut client, &mut server)
                .expect("gRPC request transfer");
            assert_eq!(streams.len(), 1);
            let id = streams[0];

            server
                .streams()
                .headers()
                .respond(
                    id,
                    fields::Fields::new(&Metadata::new()),
                    Boundary::More,
                )
                .expect("response head");
            let prefix = Frame::try_header(Compression::Plain, 3).expect("message header");
            let sent = server
                .streams()
                .try_parts(id, &prefix, b"bad", Boundary::End)
                .expect("terminal DATA without grpc-status");
            assert!(matches!(sent, DataOutcome::Sent(count) if count.get() == prefix.len() + 3));
            let wire = server.output().first().to_vec();

            client
                .ingest(&wire)
                .expect("missing status remains per-call");
            let result = client.try_poll(&call)
                .expect("completed unary lookup")
                .expect("missing-status completion");
            assert_eq!(result.status.code(), Code::Unknown);
            assert!(matches!(
                Diagnostic::from(&result.status),
                Diagnostic::HttpStatus(status::Code::OK)
            ));
            let failure = client.try_poll(&call)
                .err()
                .expect("retired unary completion");
            let (index, epoch, actual) = match Diagnostic::from(&failure) {
                Diagnostic::Claim(Claim::Key {
                    action: Action::Completion,
                    index,
                    generation: epoch,
                    observation: key::Observation::Free { actual },
                }) => Some((index, epoch, actual)),
                _ => None,
            }
            .expect("free unary completion");

            let next = client.try_start(b"/proof/Unary",
                None,
                &metadata,
                &mut Bytes,
                &request,
            )
            .into_result()
            .expect("terminal failure returns call and completion capacity");
            let failure = client.try_poll(&call)
                .err()
                .expect("stale unary completion");
            assert!(matches!(
                Diagnostic::from(&failure),
                Diagnostic::Claim(Claim::Key {
                    action: Action::Completion,
                    index: observed,
                    generation: queried,
                    observation: key::Observation::Generation { actual: current },
                }) if observed == index && queried == epoch && current == actual
            ));
            client.cancel_unary(next);
        },
    )
    .expect("one-call unary client");
}

#[test]
fn early_reply_reclaims() {
    for closed in [false, true] {
        let limits = Settings::new(Some(1), Some(1), None, None)
            .try_build()
            .expect("gRPC fixture limits");
        Session::<o3::buffer::storage::Shared>::with_limits(
            client::Plan::<section::Plan>::new(limits.calls()).expect("valid H2 client plan"),
            limits,
            |mut client| {
                let mut server = Connection::<ServerRole>::try_new().expect("valid H2 server plan");
                let metadata = Metadata::new();
                let stream = client.open_request(b"/proof/Upload", None, &metadata)
                    .expect("first upload identity");
                let streams = transfer::try_request(&mut client, &mut server)
                    .expect("gRPC request transfer");
                assert_eq!(streams.len(), 1);
                let id = streams[0];

                Response::new(&mut server, id)
                    .try_respond(b"early-unary-response")
                    .expect("gRPC response fixture");
                transfer::try_response(&mut client, &mut server)
                    .expect("gRPC response transfer");
                if closed {
                    let call = client.finish(stream)
                        .expect("close request after its response completes");
                    client.cancel_unary(call);
                } else {
                    client.cancel_request(stream);
                }

                let next = client.open_request(b"/proof/Upload", None, &metadata)
                    .expect("early unary response and open request are reclaimed together");
                client.cancel_request(next);
            },
        )
        .expect("one-call client-streaming client");
    }
}
