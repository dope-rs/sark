use sark_h2::server::app;
pub mod common;

use sark_grpc::server::{Bank, runtime::run::Application};

use common::grpc::settings::Error as ServeError;

use std::{cell::Cell};

use common::grpc::{
    call::{
        borrowed::Borrowed,
        egress::{
            failure::Active,
            reply::{self, Reply},
            streams::AfterMessage,
        },
    },
    settings::Settings,
    wire::Peer,
};
use dope_test::harness::server::Pair;
use sark_core::manifold::stream::{Boundary, Section};
use sark_grpc::{
    Code,
    server::{
        config::{Limits, Output},
    },
};
use sark_h2::{
    conn,
    frame::numbers::ErrorCode,
    hpack::encode::fields,
    stream::Id,
};

#[test]
fn reports_write_failure() {
    let pair = Pair::bind().expect("gRPC reporting pair");
    let settings = Settings::new(pair.addr(), Limits::default());
    pair.run(
        move |context, listener| {
            let calls = Cell::new(0);
            let reports = Cell::new(0);
            let observed = Cell::new(None);
            let report = common::grpc::settings::Diagnostic {
                reports: &reports, observed: &observed,
            };
            let bank = Bank::try_new(settings.connections.count(), settings.limits)
                .map_err(ServeError::Bank)?;
            let retired = settings.try_report(
                Application::new(Borrowed(&calls), &bank),
                context,
                listener,
                report,
                |cause| panic!("{cause:?}"),
            )
                .expect("gRPC server");
            assert!(
                retired.is_empty(),
                "unexpected server retirement: {retired:?}"
            );
            assert_eq!(reports.get(), 1);
            assert!(matches!(
                observed.take(),
                Some(app::Error::Connection(conn::Error::HeaderEncode(
                    fields::Error::List {
                        used: 0,
                        name: 7,
                        value: 3,
                        limit: 1,
                    }
                )))
            ));
            assert_eq!(calls.get(), 0);
            Ok::<(), ServeError>(())
        },
        |address| {
            assert_eq!(
                Peer::try_rejected::<1>(address, b"/invalid", Boundary::End)
                    .expect("rejected request"),
                [ErrorCode::InternalError]
            );
        },
    )
    .expect("gRPC reporting integration");
}

#[test]
fn active_write() {
    let pair = Pair::bind().expect("gRPC active failure pair");
    let settings = Settings::new(
        pair.addr(),
        Limits::default().try_calls(1).expect("one call slot"),
    );
    pair.run(
        move |context, listener| {
            let calls = Cell::new(0);
            let reports = Cell::new(0);
            let report = common::grpc::settings::Rejected(&reports);
            let bank = Bank::try_new(settings.connections.count(), settings.limits)
                .map_err(ServeError::Bank)?;
            let retired = settings.try_report(
                Application::new(Active(&calls), &bank),
                context,
                listener,
                report,
                |cause| panic!("{cause:?}"),
            )
                .expect("gRPC server");
            assert!(
                retired.is_empty(),
                "unexpected server retirement: {retired:?}"
            );
            assert_eq!(calls.get(), 2);
            assert_eq!(reports.get(), 2);
            Ok::<(), ServeError>(())
        },
        |address| {
            assert_eq!(
                Peer::try_rejected::<2>(address, b"/failure/active", Boundary::More)
                    .expect("active request resets"),
                [ErrorCode::InternalError; 2]
            );
        },
    )
    .expect("gRPC active failure integration");
}

#[test]
fn response_phase() {
    for (window, invalid) in [(0, true), (9, true), (9, false), (7, true), (7, false)] {
        let pair = Pair::bind().expect("gRPC error phase pair");
        let limits =
            Limits::default().with_output(Output::try_new(1, 9).expect("one response capacity"));
        let settings = Settings::new(pair.addr(), limits);
        pair.run(
            move |context, listener| {
                let bank = Bank::try_new(settings.connections.count(), settings.limits)
                    .map_err(ServeError::Bank)?;
                let retired = settings.try_serve_on(
                    Application::new(AfterMessage, &bank),
                    context,
                    listener,
                    |cause| panic!("{cause:?}"),
                )
                    .expect("gRPC server");
                assert!(
                    retired.is_empty(),
                    "unexpected server retirement: {retired:?}"
                );
                Ok::<_, ServeError>(())
            },
            |address| {
                let result = Reply::try_failure(address, window, invalid);
                if window == 7 {
                    assert!(matches!(
                        result,
                        Err(reply::Error::Reset {
                            stream: Id::FIRST_CLIENT,
                            code: ErrorCode::InternalError,
                        })
                    ));
                    return;
                }
                let reply = result.expect("failure trailers");
                if window == 0 {
                    assert!(reply.messages.is_empty());
                } else {
                    assert_eq!(reply.messages, [b"sent".to_vec()]);
                }
                assert!(matches!(
                    reply.headers.as_slice(),
                    [(Section::Initial, _), (Section::Trailing, _)]
                ));
                assert_eq!(
                    reply.status().expect("failure status").code(),
                    Code::Internal
                );
            },
        )
        .expect("gRPC error phase integration");
    }
}
