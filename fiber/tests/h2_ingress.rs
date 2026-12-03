use dope::core::executor::{Build as _, session::Session};
pub mod common;

use std::{cell::Cell, fmt, net::SocketAddr, time::Duration};

use common::h2::{
    apps::{DUPLEX_LAYOUT, H2TaskApp, Layout as _},
    events::{Count, Log},
    facts::{Ingress, ROUTE, State},
    peer::Peer,
    server::{CONFIG, Request, Server},
};
use dope::core::driver::life::creation;
use dope::core::driver::route::{FrameworkTag, KeyTag, Tag, kind};
use dope::core::driver::settings::claim::Needs;
use dope::core::io::socket::Listener;
use dope::manifold::network::{listener, wire};
use dope::manifold::timing;
use dope::runtime::random::HashState;
use dope_test::{fibers, reclaim::Reports};
use o3::base::cell::region::Token;
use sark_core::manifold::stream::Boundary;
use sark_h2::server::task::timers;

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
    let mut reports = Reports::new(layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    let facts = Cell::new(Vec::new());
    ().try_run(layout, (), (), &mut reports, |(), _, session| {
        Token::scope(|brand| {
            let wire = wire::Identity;
            {
                let watch = listener::Watch::new();
                let hash = HashState::new(&session.driver(), listener::Domain::for_listener(ROUTE));
                let prepared = plan
                    .tasks(8)
                    .observe(Log(&facts, |cause: &dyn fmt::Debug| {
                        eprintln!("lifecycle diagnostic: {cause:?}");
                    }))
                    .prepare_in(wire, hash, &mut session.driver())
                    .expect("H2 storage");
                let prepared = prepared
                    .try_config(timers::Disabled, ())
                    .expect("H2 protocol and retention");
                let router = H2TaskApp::try_h2::<wire::Identity, KeyTag<ROUTE>>(
                    brand,
                    &server.state,
                    sark_fiber::Config::new(8),
                    prepared.binding(session.driver().driver_ref()),
                )
                .expect("H2 application");
                server.state.layout.set(Some(router.layout()));
                let listener = prepared
                    .build(router, &watch, &mut session.driver())
                    .expect("H2 listener");

                Session::run_for(session, listener, Duration::from_secs(5), |app| {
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
                    assert_eq!(
                        fibers::TEST
                            .try_wait(
                                app,
                                &Count {
                                    facts: &facts,
                                    event: "response-committed"
                                },
                                (BURST + 1) as u32,
                            )
                            .expect("H2 ingress progress"),
                        fibers::Wait::Reached
                    );
                    drop((flood_io, probe_io));
                    assert_eq!(
                        fibers::TEST
                            .try_wait(
                                app,
                                &Count {
                                    facts: &facts,
                                    event: "session-closed"
                                },
                                2,
                            )
                            .expect("H2 retirement"),
                        fibers::Wait::Reached
                    );
                    let ingress = server.state.ingress.as_ref().expect("ingress fixture");
                    assert!(ingress.probe_seen_at.get() < BURST);
                    assert_eq!(ingress.flood_started.get(), BURST);
                })
                .expect("runtime");
            };
        })
    })
    .as_ref()
    .map_err(|error| error.cause())
    .expect("H2 topology");
    assert_eq!(server.state.observed(), (false, None, Some(DUPLEX_LAYOUT)));
    assert!(
        reports.events().expect("H2 reclaim ownership").is_empty(),
        "retirement: {reports:?}"
    );
}
