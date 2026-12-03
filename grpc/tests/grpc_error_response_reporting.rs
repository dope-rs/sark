pub mod common;

use std::cell::Cell;

use common::grpc::{
    settings::{Diagnostic, Settings},
    wire::Peer,
};
use dope_test::harness::server::Pair;
use o3::alloc;
use sark_core::manifold::stream::Boundary;
use sark_grpc::server::{Bank, config::Limits};
use sark_h2::{conn, frame::numbers::ErrorCode, hpack::encode::fields, server::app};

#[test]
fn reports_write_failure() {
    let pair = Pair::bind().expect("gRPC reporting pair");
    let settings = Settings::new(pair.addr(), Limits::default());
    pair.run(
        move |context, listener| {
            let reports = Cell::new(0);
            let observed = Cell::new(None);
            let report = Diagnostic {
                reports: &reports,
                observed: &observed,
            };
            let bank = Bank::try_new(settings.connections.count(), settings.limits)?;
            let retired = settings
                .try_serve(&bank, context, listener, report, |native| {
                    assert!(matches!(&native, Ok(Ok(Ok(Ok(()))))), "{native:?}");
                })
                .expect("server");
            assert!(retired.is_empty(), "unexpected retirement: {retired:?}");
            assert_eq!(reports.get(), 2);
            assert!(matches!(
                observed.take(),
                Some(app::Error::Connection(conn::Error::HeaderEncode(
                    fields::Error::List {
                        used: 0,
                        name: 7,
                        value: 3,
                        limit: 1
                    }
                )))
            ));
            Ok::<_, alloc::Error>(())
        },
        |address| {
            assert_eq!(
                Peer::try_rejected::<2>(address, b"/invalid", Boundary::End)
                    .expect("rejected requests"),
                [ErrorCode::InternalError; 2]
            );
        },
    )
    .expect("gRPC reporting integration");
}
