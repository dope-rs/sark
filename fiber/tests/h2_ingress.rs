pub mod common;

use std::{cell::Cell, fmt, net::SocketAddr, time::Duration};

use common::h2::{
    apps::{DUPLEX_LAYOUT, H2TaskApp, Layout as _},
    events::{Count, Log},
    facts::{Ingress, ROUTE, State},
    peer::{Peer, try_send},
    server::{CONFIG, Request, Server},
};
use dope::core::driver::route::{FrameworkTag, KeyTag, Tag, kind};
use dope::core::io::socket::Listener;
use dope::manifold::app::Host;
use dope::manifold::timing;
use dope::manifold::network::wire;
use dope::runtime::executor::session;
use dope::core::driver::settings::claim::Needs;
use dope_test::scope::{Driver, Run};
use dope_fiber::task::storage::scope::Brand;
use dope_test::{fibers, reclaim::Reports};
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
    let mut done = session::Completion::new();
    Driver::new(layout).run(
        (),
        Run::new(|_, mut session| {
        Brand::with(|brand| {
            let wire =
                wire::domain::Local::new(wire::Identity);
            {
                let watch = dope::manifold::network::listener::Watch::new();
                let hash = dope::runtime::random::HashState::new(&session.driver(),
                    dope::manifold::network::listener::Domain::for_listener(ROUTE));
                let prepared = plan.tasks(8)
                .observe(Log(&facts, |cause: &dyn fmt::Debug| {
                    eprintln!("lifecycle diagnostic: {cause:?}");
                }))
                .prepare_in(wire, hash, &mut session.driver()).expect("H2 storage");
                let prepared = prepared.try_configure(timers::Disabled, sark_h2::server::task::service::Native::new()).expect("H2 protocol and retention");
                let router = H2TaskApp::try_multiplexed::<wire::Identity, KeyTag<ROUTE>, _>(
                brand,
                &server.state,
                sark_fiber::Config::new(8), prepared.binding(session.driver().driver_ref())).expect("H2 application");
                server.state.layout.set(Some(router.layout()));
                let listener = prepared.build(router, &watch, &mut session.driver()).expect("H2 listener");
            
                    session
                        .with_quiesce(
                            &mut done,
                            Host::new(listener),
                            Duration::from_secs(5),
                            |mut app| {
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
                                    let stream = flood
                                        .streams()
                                        .headers()
                                        .request(
                                            Request::new(b"/ingress-flood")
                                                .try_headers()
                                                .expect("fields"),
                                            Boundary::More,
                                        )
                                        .expect("flood request");
                                    try_send(&mut flood, stream, b"flood", Boundary::End)
                                        .expect("H2 peer send");
                                }
                                probe
                                    .streams()
                                    .headers()
                                    .request(
                                        Request::new(b"/ingress-probe")
                                            .try_headers()
                                            .expect("fields"),
                                        Boundary::End,
                                    )
                                    .expect("probe request");
                                Peer::new(&mut flood_io, &mut flood)
                                    .try_flush()
                                    .expect("H2 peer flush");
                                Peer::new(&mut probe_io, &mut probe)
                                    .try_flush()
                                    .expect("H2 peer flush");
                                // Both connections have queued input before the first drive.
                                assert_eq!(
                                    fibers::TEST
                                        .try_wait(
                                            &mut app,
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
                                            &mut app,
                                            &Count {
                                                facts: &facts,
                                                event: "session-closed"
                                            },
                                            2,
                                        )
                                        .expect("H2 retirement"),
                                    fibers::Wait::Reached
                                );
                                let ingress =
                                    server.state.ingress.as_ref().expect("ingress fixture");
                                assert!(ingress.probe_seen_at.get() < BURST);
                                assert_eq!(ingress.flood_started.get(), BURST);
                            },
                        )
                        .expect("runtime");
                
            };
        })
    }),
        |event| reports.push(event),
        |result| {
                    result
                        .as_ref()
                        .map_err(|error| error.cause())
                        .expect("H2 topology");
                },
    );
    assert_eq!(server.state.observed(), (false, None, Some(DUPLEX_LAYOUT)));
    assert!(
        reports.events().expect("H2 reclaim ownership").is_empty(),
        "retirement: {reports:?}"
    );
}
