pub mod common;

use dope_test::harness::Executor;
use o3::buffer::resident::bound;

use std::{cell::Cell, convert::Infallible, net::TcpStream, ops::ControlFlow, time::Duration};

use common::session::Connect;
use dope::core::driver::route::{FrameworkTag, Tag, kind};
use dope::core::driver::settings;
use dope::core::driver::settings::claim::Needs;
use dope::core::executor::session::OBSERVE;
use dope::core::topology::lending;
use dope::manifold;
use dope::manifold::{
    network::{listener, wire},
    timing::Throughput,
};
use dope::runtime::random::HashState;
use dope_test::{harness::server::Pair, reclaim::Reports};
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    conn::{event::Event, machine::Connection},
    server::{runtime::app::App, service},
};
use sark_http::field::metadata::block::Response;

use crate::common::body::{
    self, LIMITS, Peer,
    fairness::{BURST, Fairness, Trace},
};

#[test]
fn yields_and_retains_owner() {
    for budget in [LIMITS.max_outbound_bytes, 1] {
        let mut limits = LIMITS;
        limits.max_outbound_bytes = budget;
        let pair = Pair::bind().expect("H2 fairness harness");
        let bind = pair.addr();
        pair.run(
            move |context, listener| {
                let trace = Trace::default();
                let socket = TcpStream::connect_timeout(&bind, Duration::from_secs(3))
                    .expect("H2 probe connection");
                socket.set_nodelay(true).expect("probe TCP_NODELAY");
                socket
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .expect("probe read deadline");
                socket
                    .set_write_timeout(Some(Duration::from_secs(3)))
                    .expect("probe write deadline");
                let mut peer =
                    Connection::<Response>::try_new().expect("default H2 client plan is valid");
                let id = peer
                    .try_request(b"/ingress-probe", b"5", Boundary::More)
                    .expect("start ingress probe request");
                peer.try_send_all(id, b"probe", true)
                    .expect("H2 request DATA");
                let probe = Cell::new(Some((socket, peer, id)));
                let handler = Fairness {
                    trace: &trace,
                    first: || {
                        assert_eq!(
                            trace.flood.get(),
                            1,
                            "the first flood handler queues the probe",
                        );
                        let (mut socket, mut peer, id) = probe.take().expect("probe queued");
                        peer.try_flush(&mut socket).expect("H2 peer flush");
                        probe.set(Some((socket, peer, id)));
                    },
                };
                let plan = body::try_plan(limits, bind)
                    .expect("H2 server plan")
                    .with_bound(listener);
                let layout = Needs::from_tree(&plan)
                    .and_then(|needs| needs.apply_to(settings::Config::for_profile::<Throughput>()))
                    .expect("H2 server resources");
                let mut reports = Reports::<1>::new(layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
                let native = Executor(context, layout).try_run(
                    &mut reports,
                    |session, domains, seed| {
                        let (install, protocol) = plan.into_install(wire::Identity);
                        let app = App::try_sync(
                            service::Route::<_, bound::Unbounded>::new(handler),
                            protocol,
                            (),
                        )
                        .map_err(manifold::BuildError::Factory)
                        .map_err(lending::Error::Build)?;
                        let hash = HashState::new(session.driver(), listener::Domain::for_listener(0));
                        let prepared = install
                            .prepare(hash, session.driver(), seed.split().1.split().1.rank::<0>())
                            .map_err(manifold::BuildError::Create)
                            .map_err(lending::Error::Build)?;
                        let watch = listener::Watch::new();
                        let result = {
                            let native = prepared
                                .build(app, &watch, session.driver(), domains)
                                .map_err(manifold::BuildError::Create)
                                .map_err(lending::Error::Build)?;
                            OBSERVE.run(session, native, (), |app| {
                                app.run(Duration::from_secs(3)).inspect(|_| {
                                    let at = trace.seen.get().expect("probe dispatched");
                                    assert!(at < BURST,
                                        "probe dispatched only after all {BURST} flood owners ({at})");
                                    assert_eq!(trace.flood.get(), BURST);
                                }).map(ControlFlow::Continue)
                            })
                        };
                        watch.finish(result).map_err(lending::Error::Run)
                    },
                );
                match native.expect("H2 native retirement") {
                    Ok((result, shutdown)) => {
                        assert!(shutdown.is_none(), "{shutdown:?}");
                        result.as_ref().expect("H2 execution");
                    }
                    Err(lending::Error::Build(cause)) => panic!("H2 construction: {cause:?}"),
                    Err(lending::Error::Run(cause)) => panic!("H2 session: {:?}", cause.cause()),
                }
                let (mut socket, mut peer, id) = probe.take().expect("probe queued");
                assert_eq!(
                    peer.try_read(&mut socket, id).expect("H2 response body"),
                    b"probe"
                );
                reports.assert_empty();
                assert_eq!(
                    trace.mismatch.get(),
                    None,
                    "request and response DATA owner"
                );
                Ok::<(), Infallible>(())
            },
            move |address| {
                let mut bulk_io = address
                    .try_connect(Duration::from_secs(5))
                    .expect("H2 peer connection");
                let mut bulk =
                    Connection::<Response>::try_new().expect("default H2 client plan is valid");
                let mut streams = Vec::with_capacity(BURST);
                for _ in 0..BURST {
                    let stream = bulk
                        .try_request(b"/ingress-flood", b"5", Boundary::More)
                        .expect("start ingress flood request");
                    bulk.try_send_all(stream, b"flood", true)
                        .expect("H2 request DATA");
                    streams.push(stream);
                }
                bulk.try_flush(&mut bulk_io).expect("H2 peer flush");
                let mut bodies = vec![Vec::new(); BURST];
                let mut ended = vec![false; BURST];
                let mut input = [0; 16 * 1024];
                loop {
                    let event = bulk
                        .try_event(&mut bulk_io, &mut input)
                        .expect("H2 flood responses");
                    assert!(
                        !matches!(event.get(), Event::StreamReset { .. }),
                        "flood stream reset"
                    );
                    let (key, edge, data) = match *event.get() {
                        Event::Head {
                            stream_id: key,
                            boundary,
                            ..
                        }
                        | Event::Trailers {
                            stream_id: key,
                            boundary,
                            ..
                        } => (key, boundary, None),
                        Event::Data {
                            stream_id: key,
                            ref data,
                            boundary,
                        } => (key, boundary, Some(data)),
                        _ => {
                            event.discard();
                            continue;
                        }
                    };
                    let index = streams
                        .iter()
                        .position(|id| *id == key.id())
                        .expect("flood response stream");
                    if let Some(data) = data {
                        for part in data.chunks() {
                            bodies[index].extend_from_slice(part);
                        }
                    }
                    if matches!(edge, Boundary::End) {
                        assert!(!ended[index], "flood response ended twice");
                        ended[index] = true;
                    }
                    event.discard();
                    if ended.iter().all(|done| *done) {
                        break;
                    }
                }
                assert!(bodies.iter().all(|body| body == b"flood"));
                assert_eq!(bulk.state().streams().active_len(), 0);
                bulk.ping(body::PROBE).expect("ping after final response");
                bulk.try_ping(&mut bulk_io).expect("idle connection resumes");
            },
        )
        .expect("body-credit fairness E2E");
    }
}
