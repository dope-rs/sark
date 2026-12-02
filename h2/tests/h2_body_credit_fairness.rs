pub mod common;

use o3::buffer::resident::bound;

use std::{cell::Cell, convert::Infallible, net::TcpStream, time::Duration};

use common::session::Connect;
use dope::core::driver::life::creation::Attempt;
use dope::core::driver::life::domain::Teardown;
use dope::core::driver::route::{FrameworkTag, Tag, kind};
use dope::core::driver::settings;
use dope::core::driver::settings::claim::Needs;
use dope::core::executor::Build as _;
use dope::core::executor::session::Completion;
use dope::core::topology::lending;
use dope::manifold;
use dope::manifold::network::{listener, wire};
use dope::runtime::random::HashState;
use dope_test::{harness::server::Pair, reclaim::Reports};
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    ClientRole,
    conn::{event::Event, machine::Connection},
    server::{runtime::app::App, service},
};

use crate::common::body::{
    Configure, LIMITS, Peer,
    fairness::{BURST, Fairness, Trace},
    headers,
};

#[test]
fn yields_and_retains_owner() {
    let pair = Pair::bind().expect("H2 fairness harness");
    let bind = pair.addr();
    pair.check(
        move |context, listener| {
            let trace = Trace::default();
            let socket = TcpStream::connect_timeout(&bind, Duration::from_secs(3))
                .expect("H2 probe connection");
            socket.set_nodelay(true).expect("probe TCP_NODELAY");
            socket.set_read_timeout(Some(Duration::from_secs(5))).expect("probe read deadline");
            socket.set_write_timeout(Some(Duration::from_secs(3))).expect("probe write deadline");
            let mut peer = Connection::<ClientRole>::try_new().expect("default H2 client plan is valid");
            let id = peer.streams().headers().request(
                headers(b"/ingress-probe", b"5").expect("request fields"),
                Boundary::More,
            ).expect("start ingress probe request");
            peer.try_send_all(id, b"probe", true).expect("H2 request DATA");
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
            let plan = LIMITS.try_plan(bind).expect("H2 server plan").with_bound(listener);
            let layout = Needs::from_tree(&plan)
                .and_then(|needs| needs.apply_to(settings::Config::for_profile::<manifold::timing::Throughput>()))
                .expect("H2 server resources");
            let mut reports = Reports::<1>::new(
                layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE],
            );
            let mut finish = Completion::new();
            let mut attempt = Attempt::new();
            let mut teardown = Teardown::default();
            let generation = context.try_build(&mut attempt, layout)
                .unwrap_or_else(|cause| panic!("driver: {:?}", cause.kind()));
            let outcome = generation.run(
                &mut teardown, (), (),
                |(), _, session| {
                    let (install, protocol) = plan.into_install(wire::Identity);
                    let app = App::<_, _, wire::Identity>::try_sync(
                        service::Route::<_, bound::Unbounded>::new(handler), protocol, listener::handler::failures::Close,
                    ).map_err(manifold::BuildError::Factory).map_err(lending::Error::Build)?;
                    let hash = HashState::new(&session.driver(), listener::Domain::for_listener(0));
                    let prepared = install.prepare(hash, &mut session.driver())
                        .map_err(manifold::BuildError::Create).map_err(lending::Error::Build)?;
                    let watch = listener::Watch::new();
                    let completed = {
                        let native = prepared.build(app, &watch, &mut session.driver())
                            .map_err(manifold::BuildError::Create).map_err(lending::Error::Build)?;
                        match session.admit((), None) {
                            Ok(session) => session.with_app(manifold::app::Host::new(native), |app| {
                                app.run_for(Duration::from_secs(3)).inspect(|_| {
                                    let at = trace.seen.get().expect("probe dispatched");
                                    assert!(at < BURST,
                                        "probe dispatched only after all {BURST} flood owners ({at})");
                                    assert_eq!(trace.flood.get(), BURST);
                                }).map(std::ops::ControlFlow::Continue)
                            }),
                            Err(failed) => failed,
                        }
                    };
                    watch.finish(completed.finish(&mut finish))
                },
                &mut reports,
            );
            match &outcome {
                Ok(Ok(result)) => { result.as_ref().expect("H2 execution"); }
                Ok(Err(lending::Error::Build(cause))) => panic!("H2 construction: {cause:?}"),
                Ok(Err(lending::Error::Run(cause))) => panic!("H2 session: {:?}", cause.cause()),
                Err(cause) => panic!("H2 native retirement: {:?}", cause.cause()),
            }
            drop(outcome);
            let (mut socket, mut peer, id) = probe.take().expect("probe queued");
            assert_eq!(peer.try_read(&mut socket, id).expect("H2 response body"), b"probe");
            assert!(reports.events().expect("H2 retirement").is_empty(), "retirement: {reports:?}");
            assert_eq!(trace.mismatch.get(), None, "request and response DATA owner");
            Ok::<(), Infallible>(())
        },
        move |address| {
            let mut bulk_io = address.try_connect(Duration::from_secs(5)).expect("H2 peer connection");
            let mut bulk =
                Connection::<ClientRole>::try_new().expect("default H2 client plan is valid");
            let mut streams = Vec::with_capacity(BURST);
            for _ in 0..BURST {
                let stream = bulk.streams().headers()
                    .request(
                        headers(b"/ingress-flood", b"5").expect("request fields"),
                        Boundary::More,
                    )
                    .expect("start ingress flood request");
                bulk.try_send_all(stream, b"flood", true).expect("H2 request DATA");
                streams.push(stream);
            }
            bulk.try_flush(&mut bulk_io).expect("H2 peer flush");
            let mut bodies = vec![Vec::new(); BURST];
            let mut ended = vec![false; BURST];
            bulk.try_events(&mut bulk_io, |event| {
                assert!(!matches!(&event, Event::StreamReset { .. }), "flood stream reset");
                let (key, edge, data) = match event {
                    Event::Head { stream_id: key, boundary, .. }
                    | Event::Trailers { stream_id: key, boundary, .. } => (key, boundary, None),
                    Event::Data { stream_id: key, data, boundary } => (key, boundary, Some(data)),
                    _ => return None,
                };
                let index = streams.iter().position(|id| *id == key.id()).expect("flood response stream");
                if let Some(data) = data {
                    for part in data.chunks() {
                        bodies[index].extend_from_slice(part);
                    }
                }
                if matches!(edge, Boundary::End) {
                    assert!(!ended[index], "flood response ended twice");
                    ended[index] = true;
                }
                ended.iter().all(|done| *done).then_some(())
            }).expect("H2 flood responses");
            assert!(bodies.iter().all(|body| body == b"flood"));
        },
        |result| result.expect("H2 server runtime"),
    )
    .expect("body-credit fairness E2E");
}
