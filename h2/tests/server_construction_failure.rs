pub mod common;

use o3::buffer::resident::bound;

use std::{cell::Cell, pin::Pin};

use common::recipe::{Construction, Lexical};
use dope::core::driver::route::KeyTag;
use dope::core::driver::settings;
use dope::manifold::network::listener::handler::Application;
use dope::manifold::network::wire;
use o3::alloc;
use sark_h2::server::{
    self,
    runtime::{self, app},
    service,
};

#[test]
fn reports_construction() {
    let calls = Cell::new(0);
    let observed = Cell::new(None);
    let report = Construction(&observed);
    let plan = server::Plan::new(
        server::Config {
            max_request_body_bytes: 0,
            max_request_body_chunks: 0,
            max_connection_body_bytes: 0,
            max_connection_body_chunks: 0,
            max_outbound_bytes: 4096,
        },
        settings::Receive::fixed::<2, 4096>(),
    )
    .expect("server plan");
    let mut app = app::App::<KeyTag<0>, _, wire::Identity, _>::try_sync(
        service::Route::<_, bound::Unbounded>::new(Lexical(&calls)),
        plan,
        report,
    )
    .expect("application admission");
    Application::<KeyTag<0>>::build_failed(
        Pin::new(&mut app),
        runtime::Build::App(alloc::Error::Overflow),
    );
    assert_eq!(observed.take(), Some(runtime::Build::App(alloc::Error::Overflow)));
}
