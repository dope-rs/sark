pub mod common;

use std::cell::Cell;

use common::grpc::{
    settings::{Diagnostic, Error, Settings},
    wire::Peer,
};
use dope_test::harness::server::Pair;
use sark_core::{life::session::report::On, manifold::stream::Boundary};
use sark_grpc::server::config::Limits;
use sark_h2::{conn, frame::numbers::ErrorCode, hpack::encode::fields};

#[test]
fn reports_write_failure() {
    let pair = Pair::bind().expect("gRPC reporting pair");
    let settings = Settings::new(pair.addr(), Limits::default());
    pair.check(
        move |context, listener| {
            let reports = Cell::new(0);
            let closed = Cell::new(None);
            let expected = conn::Error::HeaderEncode(fields::Error::List {
                used: 0,
                name: 7,
                value: 3,
                limit: 1,
            });
            let report = On(Diagnostic {
                reports: &reports,
                expected: &expected,
                closed: &closed,
            });
            settings.try_serve(context, listener, report)?;
            assert_eq!(reports.get(), 2);
            let close = closed
                .take()
                .expect("close report")
                .expect("server construction");
            assert_eq!(close.exchanges, 1);
            assert_eq!(close.credit, 0);
            assert!(close.owners.is_empty());
            Ok::<_, Error>(())
        },
        |address| {
            assert_eq!(
                Peer::try_rejected::<2>(address, b"/invalid", Boundary::End)
                    .expect("rejected requests"),
                [ErrorCode::InternalError; 2]
            );
        },
        |result| result.expect("gRPC server"),
    )
    .expect("gRPC reporting integration");
}
