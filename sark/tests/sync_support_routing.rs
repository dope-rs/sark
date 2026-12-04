use dope::core::executor::{Build as _, session::Session};
use std::convert::Infallible;
use std::net::TcpStream;

use dope::{
    core::{
        driver::{
            route::{FrameworkTag, KeyTag, Tag, kind},
            settings::{self, claim::Needs},
        },
        io::{socket, socket::option::Switch},
    },
    manifold::{
        self,
        network::{
            listener::{self, config},
            wire,
        },
        timing,
    },
    net::tcp,
    runtime::random::HashState,
};
use dope_test::{harness::server::Pair, reclaim};
use sark_core::manifold::stream::Boundary;
use sark_h2::{ClientRole, conn::machine::Connection, server};
use sark_http::field;

pub mod common;

use crate::common::sync::StaticRouter;

#[test]
fn static_uses_zero_flights() {
    use std::{io, num::NonZero, time::Duration};

    use dope::{core::driver::route::table::conn, manifold::app::env::quota};
    use sark_h2::server::runtime;

    let harness = Pair::bind().expect("H2 router harness");
    let plan = runtime::Plan::<KeyTag<0>>::new(
        config::Prepared {
            bind: harness.addr(),
            connections: conn::Capacity::fixed::<1>(),
            per_ip: Some(quota::PerIp::from(NonZero::<u32>::MIN)),
            direct_flights: 0.into(),
            backlog: socket::Backlog::fixed::<1>(),
            stream: tcp::StreamConfig {
                no_delay: Some(Switch::On),
                ..Default::default()
            },
            transport: socket::Config::for_tcp(Some(socket::Reuse::Port), None),
            egress: Default::default(),
        },
        settings::Receive::fixed::<2, { 16 << 10 }>(),
        server::Config {
            max_request_body_bytes: 1,
            max_request_body_chunks: 1,
            max_connection_body_bytes: 1,
            max_connection_body_chunks: 1,
            max_outbound_bytes: 16 << 10,
        },
    )
    .expect("static router plan");
    let mut client = Connection::<ClientRole>::try_new().expect("client fixture");
    client
        .streams()
        .headers()
        .request(
            [
                field::Entry::pseudo(
                    field::Pseudo::Method,
                    field::literal!(field::Value::try_bytes(b"GET")),
                ),
                field::Entry::pseudo(
                    field::Pseudo::Scheme,
                    field::literal!(field::Value::try_bytes(b"http")),
                ),
                field::Entry::pseudo(
                    field::Pseudo::Path,
                    field::literal!(field::Value::try_bytes(b"/static")),
                ),
                field::Entry::pseudo(
                    field::Pseudo::Authority,
                    field::literal!(field::Value::try_bytes(b"localhost")),
                ),
            ],
            Boundary::End,
        )
        .expect("static request");
    let (first, second) = client.output();
    let request = [first, second].concat();
    client.transfer().drain(request.len());
    harness
        .run(
            move |context, listener| {
                let plan = plan.with_bound(listener);
                let layout = Needs::from_tree(&plan)
                    .and_then(|needs| {
                        needs.apply_to(settings::Config::for_profile::<timing::Throughput>())
                    })
                    .expect("H2 layout");
                let mut reports =
                    reclaim::Reports::<1>::new(layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
                let outcome = context.run(
                    layout,
                    (),
                    plan,
                    &mut reports,
                    |plan, _, core| {
                        let hash =
                            HashState::new(&core.driver(), listener::Domain::for_listener(0));
                        let (pending, prepared) = plan
                            .tasks(1)
                            .prepare_in(wire::Identity, hash, &mut core.driver())
                            .map_err(manifold::BuildError::Create)?;
                        let app = StaticRouter::try_h2(
                            sark::EmptyState::REF,
                            sark_fiber::Config::new(0),
                            pending,
                            prepared.binding(core.driver().driver_ref()),
                        )
                        .map_err(manifold::BuildError::Factory)?;
                        let mut watch = listener::Watch::new();
                        let result = {
                            let (watch, wait) = watch.split();
                            let native = prepared
                                .build(app, watch, &mut core.driver())
                                .map_err(manifold::BuildError::Create)?;
                            Session::run(core, native, |app| app.drive_until(wait))
                        };
                        Ok::<_, manifold::BuildError<_>>(watch.finish(result))
                    },
                    |native| native.expect("native lifecycle"),
                );
                let result = outcome.as_ref().expect("H2 installation");
                let result = result
                    .as_ref()
                    .map_err(|cause| cause.cause())
                    .expect("H2 session");
                result.as_ref().expect("H2 server shutdown");
                drop(outcome);
                assert!(
                    reports.events().expect("H2 retirement").is_empty(),
                    "unexpected reclaimed server operations: {reports:?}"
                );
                Ok::<_, Infallible>(())
            },
            |address| {
                let mut stream = TcpStream::connect(address).expect("H2 router peer");
                stream
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .expect("peer read timeout");
                io::Write::write_all(&mut stream, &request).expect("H2 request");
                let mut received = Vec::new();
                let mut chunk = [0_u8; 4096];
                while !received
                    .windows(b"static-only".len())
                    .any(|window| window == b"static-only")
                {
                    let read = io::Read::read(&mut stream, &mut chunk).expect("H2 response");
                    assert_ne!(read, 0, "server closed before the static response");
                    received.extend_from_slice(&chunk[..read]);
                }
            },
        )
        .expect("zero-flight static router E2E");
}
