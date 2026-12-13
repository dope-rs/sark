use dope::core::executor::session::PROPAGATE;
use dope_test::harness::Executor;
pub mod common;

use std::{cell::Cell, net::SocketAddr, time::Duration};

use common::h2::{
    apps::H2TaskApp,
    events::{Count, Log},
    facts::{Ingress, ROUTE, State},
    peer::Peer,
    server::{CONFIG, Request, Server},
};
use common::server::Plan;
use dope::core::driver::settings::claim::Needs;
use dope::core::io::socket::Listener;
use dope::manifold::network::{listener, wire};
use dope::manifold::timing;
use dope::runtime::random::HashState;
use dope_test::turn;
use o3::base::cell::region::Seed;
use sark_core::manifold::stream::Boundary;

#[test]
fn ingress_yields() {
    const BURST: usize = 256;
    let listener = Listener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).expect("listener");
    let address = listener.local_addr();
    let server = Server::new(
        CONFIG,
        8,
        State {
            ingress: Some(Ingress {
                flood_started: Cell::new(0),
                probe_seen_at: Cell::new(usize::MAX),
            }),
            ..State::default()
        },
    );
    let plan = server.try_plan(address).expect("plan");
    let plan = plan.with_bound(listener);
    let layout = Needs::from_tree(&plan)
        .and_then(|needs| needs.exact::<timing::Throughput>())
        .expect("resources");
    let mut reports = Plan::reports(layout);
    let facts = Cell::new(Vec::new());
    let mut causes = Vec::new();
    Executor((), layout)
        .try_run(&mut reports, |session, domains, root| {
            Seed::scope(&mut (), |seed, ()| {
                let brand = seed.token();
                let wire = wire::Identity;
                {
                    let watch = listener::Watch::new();
                    let driver = session.driver();
                    let hash = HashState::new(driver, listener::Domain::for_listener(ROUTE));
                    let (pending, prepared) = plan
                        .tasks(8)
                        .observe(Log(&facts, &mut causes))
                        .prepare_in(wire, hash, driver, root.split().1.split().1.rank::<0>())
                        .expect("H2 storage");

                    let router = H2TaskApp::try_h2(
                        brand,
                        &server.state,
                        sark_fiber::Config::new(8),
                        pending,
                        prepared.binding(driver.driver_ref()),
                    )
                    .expect("H2 application");
                    let listener = prepared
                        .build(router, &watch, driver, domains)
                        .expect("H2 listener");

                    PROPAGATE
                        .run(session, listener, Duration::from_secs(5), |app| {
                            let (mut flood_io, mut flood) =
                                Peer::try_connect(address, Duration::from_secs(5))
                                    .expect("H2 peer connection");
                            let (mut probe_io, mut probe) =
                                Peer::try_connect(address, Duration::from_secs(5))
                                    .expect("H2 peer connection");
                            for io in [&flood_io, &probe_io] {
                                io.set_write_timeout(Some(Duration::from_secs(5)))
                                    .expect("peer write bound");
                            }
                            for _ in 0..BURST {
                                let stream = Request::new(b"/ingress-flood")
                                    .try_start(&mut flood, Boundary::More)
                                    .expect("flood request");
                                Peer::new(&mut flood_io, &mut flood)
                                    .try_send(stream, b"flood", Boundary::End)
                                    .expect("H2 peer send");
                            }
                            Request::new(b"/ingress-probe")
                                .try_start(&mut probe, Boundary::End)
                                .expect("probe request");
                            Peer::new(&mut flood_io, &mut flood)
                                .try_flush()
                                .expect("H2 peer flush");
                            Peer::new(&mut probe_io, &mut probe)
                                .try_flush()
                                .expect("H2 peer flush");
                            turn::TEST
                                .try_wait(
                                    app,
                                    &Count {
                                        facts: &facts,
                                        event: "response-committed",
                                    },
                                    (BURST + 1) as u32,
                                )
                                .expect("H2 ingress progress");
                            drop((flood_io, probe_io));
                            turn::TEST
                                .try_wait(
                                    app,
                                    &Count {
                                        facts: &facts,
                                        event: "session-closed",
                                    },
                                    2,
                                )
                                .expect("H2 retirement");
                            let ingress = server.state.ingress.as_ref().expect("ingress fixture");
                            assert!(ingress.probe_seen_at.get() < BURST);
                            assert_eq!(ingress.flood_started.get(), BURST);
                        })
                        .expect("runtime");
                };
            })
        })
        .expect("H2 topology");
    assert_eq!(server.state.observed(), (false, None), "{causes:?}");
    reports.assert_empty();
}
