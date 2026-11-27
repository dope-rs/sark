pub mod common;

use common::messages::{self, Packet};
use o3::{
    buffer::{resident, segments::Source, storage},
    mem::Rejected,
};
use sark_grpc::{
    Codec as _,
    details::Diagnostic,
    encode::Prost,
    message::Frame,
};

#[test]
fn retains_protobuf_segments() {
    let data = b"borrowed protobuf payload".to_vec();
    let mut encoded = storage::Shared::new();
    Prost::<Vec<u8>, Packet>::new()
        .encode(&data, &mut encoded)
        .expect("borrowed message encoding");
    let mut input = Source::EMPTY;
    let (first, second) = encoded.as_slice().split_at(encoded.as_slice().len() / 2);
    for bytes in [first, second] {
        input
            .try_append(Source::from(resident::Shared::from(
                storage::Shared::try_copy(bytes).expect("retained protobuf fragment"),
            )))
            .map_err(Rejected::discard)
            .expect("admitted segment capacity");
    }
    let frame = Frame::from_payload(input);
    let decoded = Prost::<Packet>::new()
        .decode_frame(frame)
        .expect("matching protobuf bytes across retained segments");
    assert_eq!(decoded.data, data);
}

#[test]
fn retains_decode_error() {
    let expected = <Packet as prost::Message>::decode(messages::TRUNCATED)
        .err()
        .expect("truncated byte field");
    let frame = Frame::from_payload(Source::from(resident::Shared::from(
        storage::Shared::try_copy(messages::TRUNCATED).expect("retained byte field"),
    )));
    let error = Prost::<Packet>::new()
        .decode_frame(frame)
        .err()
        .expect("truncated byte field");
    assert_eq!(error.code(), sark_grpc::Code::Internal);
    assert!(matches!(
        Diagnostic::from(&error),
        Diagnostic::Decode(actual) if actual == &expected
    ));
}

#[test]
fn generated_service_modes() {
    use common::{
        generated::{Record, check_server::Server},
        generated_service::Check,
        grpc::{call::egress::reply::Reply, settings::{Error, Settings}, wire::Peer},
    };
    use dope_test::harness::server::Pair;
    use prost::Message as _;
    use sark_grpc::{Code, server::{Bank, config::Limits, runtime::run::Application}};

    let pair = Pair::bind().expect("generated service listener");
    let settings = Settings::new(pair.addr(), Limits::default());
    pair.check(
        move |context, listener| {
            let bank = Bank::try_new(settings.connections.count(), settings.limits)
                .map_err(Error::Bank)?;
            let retired = settings
                .try_serve_on(Application::new(Server(Check), &bank), context, listener, |cause| {
                    panic!("{cause:?}")
                })?;
            assert!(retired.is_empty(), "{retired:?}");
            Ok::<_, Error>(())
        },
        |address| {
            let first = Record {
                number: -1,
                data: b"borrowed payload".to_vec(),
            };
            let second = Record {
                number: 8,
                data: b"second".to_vec(),
            };
            let first_wire = first.encode_to_vec();
            let second_wire = second.encode_to_vec();
            let one = [first_wire.as_slice()];
            let two = [first_wire.as_slice(), second_wire.as_slice()];
            let singleton = [first.clone()];
            let sum = [Record {
                number: 7,
                data: Vec::new(),
            }];
            let echoed = [first, second];
            let mut peer = Peer::try_config(address, Default::default()).expect("generated client");
            for (path, input, expected) in [
                (
                    b"/generated.Check/Unary".as_slice(),
                    one.as_slice(),
                    singleton.as_slice(),
                ),
                (
                    b"/generated.Check/Upload".as_slice(),
                    two.as_slice(),
                    sum.as_slice(),
                ),
                (
                    b"/generated.Check/Watch".as_slice(),
                    one.as_slice(),
                    singleton.as_slice(),
                ),
                (
                    b"/generated.Check/Chat".as_slice(),
                    two.as_slice(),
                    echoed.as_slice(),
                ),
            ] {
                let reply = Reply::try_reuse(&mut peer, path, input, true).expect("generated RPC");
                assert_eq!(reply.status().expect("status").code(), Code::Ok);
                assert_eq!(
                    reply.messages,
                    expected
                        .iter()
                        .map(|m| m.encode_to_vec())
                        .collect::<Vec<_>>()
                );
            }
            for (path, input, code) in [
                (
                    b"/generated.Check/Missing".as_slice(),
                    one.as_slice(),
                    Code::Unimplemented,
                ),
                (
                    b"/generated.Check/Unary".as_slice(),
                    two.as_slice(),
                    Code::InvalidArgument,
                ),
                (
                    b"/generated.Check/Unary".as_slice(),
                    [b"\x08".as_slice()].as_slice(),
                    Code::Internal,
                ),
            ] {
                let reply =
                    Reply::try_reuse(&mut peer, path, input, true).expect("typed rejection");
                assert_eq!(reply.status().expect("rejection status").code(), code);
                assert!(reply.messages.is_empty());
            }
        },
        |outcome| outcome.expect("generated RPC ownership"),
    )
    .expect("generated RPC ownership");
}

#[test]
fn generated_unary_service() {
    use common::{
        generated::{Record, unary_only_server::Server},
        generated_service::Check,
        grpc::{call::egress::reply::Reply, settings::{Error, Settings}},
    };
    use dope_test::harness::server::Pair;
    use prost::Message as _;
    use sark_grpc::{Code, server::{Bank, config::Limits, runtime::run::Application}};

    let pair = Pair::bind().expect("unary service listener");
    let settings = Settings::new(pair.addr(), Limits::default());
    pair.check(
        move |context, listener| {
            let bank = Bank::try_new(settings.connections.count(), settings.limits)
                .map_err(Error::Bank)?;
            let retired = settings
                .try_serve_on(Application::new(Server(Check), &bank), context, listener, |cause| {
                    panic!("{cause:?}")
                })?;
            assert!(retired.is_empty(), "{retired:?}");
            Ok::<_, Error>(())
        },
        |address| {
            let wire = Record {
                number: -1,
                data: vec![0, 255],
            }
            .encode_to_vec();
            let reply = Reply::try_exchange(
                address,
                b"/generated.UnaryOnly/Unary",
                &[wire.as_slice()],
                true,
            )
            .expect("generated unary RPC");
            assert_eq!(reply.status().expect("status").code(), Code::Ok);
            assert_eq!(reply.messages, [wire]);
        },
        |outcome| outcome.expect("unary RPC ownership"),
    )
    .expect("unary RPC ownership");
}
