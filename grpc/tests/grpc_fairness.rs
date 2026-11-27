use dope::core::driver::route::KeyTag;
use dope::core::driver::settings;
use dope::core::driver::settings::claim::Needs;
use dope::manifold;
use dope::manifold::network::{listener, wire};
use dope::manifold::network::wire::domain;
use dope::runtime::random::HashState;
use dope::core::topology::lending;
pub mod common;

use sark_grpc::server::runtime::run::Application;

use common::grpc::settings::Error as ServeError;

use std::{io::Read, net::TcpStream, time::Duration};

use dope::{
    core::{
        driver::route::{FrameworkTag, Tag, kind},
        io::socket::Listener,
    },
    core::executor::session,
};
use dope_test::{
    fibers,
    harness::{scenario::process::Deadline, server::Pair},
    reclaim::Reports,
};
use sark_core::manifold::stream::Boundary;
use sark_grpc::{
    message::Compression,
    server::{
        Bank,
        config::{Limits, Output},
    },
};
use sark_h2::{
    ClientRole,
    conn::{DataOutcome, config, machine::Connection},
    frame::numbers::ErrorCode,
};

use crate::common::{
    codec::Bytes,
    grpc::{
        call::egress::capacity::try_window,
        session::fairness::{
            BURST, CHECK, Client as _, Event, FLOOD, Fairness, HELD, OTHER_FLOOD, OUTPUT_BYTES,
            OutputFairness, OutputTrace, PROBE, Trace, assert_replies,
        },
        settings::Settings,
        wire::{Live, Peer},
    },
};

#[test]
fn event_budget() {
    Deadline::with(Duration::from_secs(30), |_| {
    let listener = Listener::bind(([127, 0, 0, 1], 0).into()).expect("gRPC fairness server");
    let bind = listener.local_addr();
    let flood_io =
        TcpStream::connect_timeout(&bind, Duration::from_secs(2)).expect("connect flood peer");
    let probe_io =
        TcpStream::connect_timeout(&bind, Duration::from_secs(2)).expect("connect probe peer");
    for socket in [&flood_io, &probe_io] {
        socket.set_nodelay(true).expect("TCP_NODELAY");
        socket
            .set_read_timeout(Some(Duration::from_secs(2)))
            .expect("reply deadline");
        socket
            .set_write_timeout(Some(Duration::from_secs(2)))
            .expect("write deadline");
    }
    let mut flood_h2 = Connection::<ClientRole>::try_new().expect("flood H2 client");
    let mut probe_h2 = Connection::<ClientRole>::try_new().expect("probe H2 client");
    let flood = flood_h2
        .streams()
        .headers()
        .request(
            Fairness::try_headers(FLOOD).expect("field fixture"),
            Boundary::More,
        )
        .expect("start flood stream");
    let fbody = Bytes::try_frames(BURST, 0, Compression::Plain, 0).expect("frame flood messages");
    assert_eq!(
        flood_h2.try_send_all(flood, &fbody).expect("gRPC DATA"),
        fbody.len(),
        "gRPC DATA write stalled"
    );
    let probe = probe_h2
        .streams()
        .headers()
        .request(
            Fairness::try_headers(CHECK).expect("field fixture"),
            Boundary::More,
        )
        .expect("start probe stream");
    let mut pbody = Vec::new();
    Bytes::try_frame(Compression::Plain, PROBE, &mut pbody).expect("frame probe message");
    assert_eq!(
        probe_h2.try_send_all(probe, &pbody).expect("gRPC DATA"),
        pbody.len(),
        "gRPC DATA write stalled"
    );
    let trace = Trace::default();
    let settings = Settings::new(bind, Limits::default());
    let bank =
        Bank::try_new(settings.connections.count(), settings.limits).expect("gRPC readiness bank");
    let recipe = Application::new(Fairness {
                        trace: &trace,
                        first: true,
                    }, &bank);
    let plan = settings.h2::<KeyTag<0>>().expect("H2 plan").with_bound(listener);
    let layout = Needs::from_tree(&plan)
        .and_then(|needs| needs.apply_to(settings::Config::for_profile::<manifold::timing::Throughput>()))
        .expect("server resources");
    let mut reports = Reports::new(layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    let mut finish = session::Completion::new();
    dope_test::scope::Driver::new(layout).run(
        (),
        dope_test::scope::Run::new(|_, mut session| {
            let (install, protocol) = plan.into_install(domain::Local::new(wire::Identity));
            let app = sark_h2::server::runtime::app::App::<KeyTag<0>, _, wire::Identity>::new(recipe, protocol, listener::handler::failures::Close)
                .map_err(manifold::BuildError::Factory).map_err(lending::Error::Build)?;
            let hash = HashState::new(&session.driver(), listener::Domain::for_listener(0));
            let prepared = install.prepare(hash, &mut session.driver())
                .map_err(manifold::BuildError::Create).map_err(lending::Error::Build)?;
            let watch = listener::Watch::new();
            let completed = {
                let native = prepared.build(app, &watch, &mut session.driver())
                    .map_err(manifold::BuildError::Create).map_err(lending::Error::Build)?;
                match session.admit(None) {
                    Ok(session) => session.with_app(manifold::app::Host::new(native), |mut app| {
                        flood_h2.try_flush(&flood_io).expect("write frames");
                        assert_eq!(
                            fibers::TEST
                                .try_wait(&mut app, &trace, 1)
                                .expect("progress drive"),
                            fibers::Wait::Reached
                        );
                        let events = trace.events.take();
                        let is_first = matches!(events.as_slice(), [Event::First]);
                        trace.events.set(events);
                        assert!(is_first);
                        assert!(
                            0 < trace.flood.get() && trace.flood.get() < BURST,
                            "the first semantic turn drained the flood"
                        );
                        probe_h2.try_flush(&probe_io).expect("write frames");
                        assert_eq!(
                            fibers::TEST
                                .try_wait(&mut app, &trace.finished.handle(), 2)
                                .expect("both replies finished"),
                            fibers::Wait::Reached
                        );
                        let events = trace.events.take();
                        assert!(matches!(events.as_slice(), [Event::First, Event::Probe(seen), Event::Done(total)] if *seen < BURST && *total == BURST), "unfair or repeated events: {events:?}");
                        trace.events.set(events);
                        assert_eq!(trace.flood.get(), BURST, "flood callback count");
                        for (socket, client, stream, echo) in [
                            (&flood_io, &mut flood_h2, flood, false),
                            (&probe_io, &mut probe_h2, probe, true),
                        ] {
                            let mut socket = Live::try_new(socket, &mut app).expect("live reply socket");
                            let mut bodies = [Vec::new()];
                            let mut done = [false];
                            let mut input = [0; 4096];
                            while !done[0] {
                                let read = socket.read(&mut input).expect("read reply");
                                assert_ne!(read, 0, "reply closed before terminal status");
                                client
                                    .ingress()
                                    .ingest(&input[..read])
                                    .expect("reply frames");
                                assert_replies(client, &[stream], &mut bodies, &mut done);
                            }
                            let msgs = Bytes::try_messages(&bodies[0]).expect("reply messages");
                            if echo {
                                assert_eq!(msgs.len(), 1);
                                assert_eq!(msgs[0], PROBE);
                            } else {
                                assert!(msgs.is_empty());
                            }
                        }
                    }),
                    Err(failed) => failed.complete(),
                }
            };
            let result = completed.finish(&mut finish);
            assert!(watch.error().is_none(), "listener accept");
            result
        }),
        |event| reports.push(event),
        |result| match result {
            Ok(Ok(value)) => value,
            Ok(Err(lending::Error::Build(cause))) => panic!("gRPC construction: {cause:?}"),
            Ok(Err(lending::Error::Run(cause))) => panic!("gRPC session: {:?}", cause.cause()),
            Err(cause) => panic!("gRPC native retirement: {:?}", cause.cause()),
        },
    );
    assert!(
        reports.events().expect("retirement owners").is_empty(),
        "retirement: {reports:?}"
    );
    })
    .expect("fairness deadline");
}

#[test]
fn output_retries() {
    for competing in [false, true] {
        Deadline::with(Duration::from_secs(30), |_| {
        let listener = Listener::bind(([127, 0, 0, 1], 0).into()).expect("output fairness server");
        let address = listener.local_addr();
        let limits = Limits::default().with_output(
            Output::try_new(2 * BURST + 3, OUTPUT_BYTES)
                .expect("finite floods and probes capacity"),
        );
        let settings = Settings::new(address, limits);
        let trace = OutputTrace::new(competing);
        let bank = Bank::try_new(settings.connections.count(), limits).expect("gRPC bank");
        let recipe = Application::new(OutputFairness(&trace), &bank);
        let plan = settings.h2::<KeyTag<0>>().expect("H2 plan").with_bound(listener);
        let layout = Needs::from_tree(&plan)
            .and_then(|needs| needs.apply_to(settings::Config::for_profile::<manifold::timing::Throughput>()))
            .expect("server resources");
        let mut reports = Reports::new(layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
        let mut finish = session::Completion::new();
        dope_test::scope::Driver::new(layout).run(
            (),
            dope_test::scope::Run::new(|_, mut session| {
                let (install, protocol) = plan.into_install(domain::Local::new(wire::Identity));
                let app = sark_h2::server::runtime::app::App::<KeyTag<0>, _, wire::Identity>::new(recipe, protocol, listener::handler::failures::Close)
                    .map_err(manifold::BuildError::Factory).map_err(lending::Error::Build)?;
                let hash = HashState::new(&session.driver(), listener::Domain::for_listener(0));
                let prepared = install.prepare(hash, &mut session.driver())
                    .map_err(manifold::BuildError::Create).map_err(lending::Error::Build)?;
                let watch = listener::Watch::new();
                let completed = {
                    let native = prepared.build(app, &watch, &mut session.driver())
                        .map_err(manifold::BuildError::Create).map_err(lending::Error::Build)?;
                    match session.admit(None) {
                        Ok(session) => session.with_app(manifold::app::Host::new(native), |mut app| {
                            let mut peer = Peer::try_config(
                                address,
                                config::Config {
                                    local_settings: config::Settings {
                                        initial_window_size: 0,
                                        ..config::Settings::DEFAULT
                                    },
                                    ..config::Config::default()
                                },
                            )
                            .expect("zero-window peer");
                            let mut floods = Vec::new();
                            if competing {
                                for path in [FLOOD, OTHER_FLOOD] {
                                    floods.push(peer.client.streams().headers().request(
                                        Fairness::try_headers(path)
                                            .expect("parked producer headers"),
                                        Boundary::More,
                                    ).expect("parked producer"));
                                }
                            }
                            let held = peer
                                .client
                                .streams()
                                .headers()
                                .request(
                                    Fairness::try_headers(HELD).expect("held headers"),
                                    Boundary::More,
                                )
                                .expect("held response");
                            for _ in 0..if competing { 2 } else { 1 } {
                                peer.client
                                    .streams()
                                    .headers()
                                    .request(
                                        Fairness::try_headers(CHECK).expect("probe headers"),
                                        Boundary::More,
                                    )
                                    .expect("blocked response");
                            }
                            peer.try_flush().expect("held and blocked requests");
                            assert_eq!(
                                fibers::TEST
                                    .try_wait(&mut app, &trace, 1)
                                    .expect("blocked probe"),
                                fibers::Wait::Reached
                            );
                            assert_eq!(trace.blocked.get(), if competing { 2 } else { 1 });
                            assert!(!trace.failed.get());
                            trace.armed.set(true);
                            if competing {
                                let body = Bytes::try_frames(1, 0, Compression::Plain, 0)
                                    .expect("producer wake");
                                for id in floods {
                                    assert!(matches!(
                                        peer.client.streams().try_send(id, &body, Boundary::More).expect("wake producer"),
                                        DataOutcome::Sent(bytes) if bytes.get() == body.len()
                                    ));
                                }
                            } else {
                                peer.client
                                    .streams()
                                    .headers()
                                    .request(
                                        Fairness::try_headers(FLOOD).expect("flood headers"),
                                        Boundary::More,
                                    )
                                    .expect("finite ready output");
                            }
                            let held = peer
                                .client
                                .status()
                                .stream_key(held)
                                .expect("held stream key");
                            peer.client
                                .streams()
                                .try_cancel(held, ErrorCode::Cancel)
                                .expect("release held response");
                            peer.try_flush().expect("ready output and capacity release");
                            try_window(&mut peer.socket, 0)
                                .expect("egress release acknowledgement");
                            assert_eq!(
                                fibers::TEST
                                    .try_wait(&mut app, &trace, 2)
                                    .expect("finite output drive"),
                                fibers::Wait::Reached
                            );
                            assert!(
                                !trace.failed.get(),
                                "the finite flood must fit alongside the probe"
                            );
                            assert!(
                                !trace.unfair.get(),
                                "blocked retry displaced the ready cursor: {:?}",
                                trace.produced.each_ref().map(|count| count.get())
                            );
                            let seen = trace.resumed.get().expect("released probe resumed");
                            assert!(
                                seen < BURST,
                                "released probe waited for all {seen} of {BURST} ready outputs"
                            );
                            drop(peer);
                        }),
                        Err(failed) => failed.complete(),
                    }
                };
                let result = completed.finish(&mut finish);
                assert!(watch.error().is_none(), "listener accept");
                result
            }),
            |event| reports.push(event),
            |result| match result {
                Ok(Ok(value)) => value,
                Ok(Err(lending::Error::Build(cause))) => panic!("gRPC construction: {cause:?}"),
                Ok(Err(lending::Error::Run(cause))) => panic!("gRPC session: {:?}", cause.cause()),
                Err(cause) => panic!("gRPC native retirement: {:?}", cause.cause()),
            },
        );
        assert!(
            reports.events().expect("retirement owners").is_empty(),
            "retirement: {reports:?}"
        );
        })
        .expect("output fairness deadline");
    }
}

#[test]
fn stream_turns() {
    let harness = Pair::bind().expect("gRPC stream fairness harness");
    let bind = harness.addr();
    let mut socket = TcpStream::connect(bind).expect("connect multiplexed peer");
    socket.set_nodelay(true).expect("multiplexed TCP_NODELAY");
    socket
        .set_read_timeout(Some(Duration::from_secs(2)))
        .expect("reply deadline");
    socket
        .set_write_timeout(Some(Duration::from_secs(2)))
        .expect("write deadline");
    let mut client = Connection::<ClientRole>::try_new().expect("multiplexed H2 client");
    let flood = client
        .streams()
        .headers()
        .request(
            Fairness::try_headers(FLOOD).expect("field fixture"),
            Boundary::More,
        )
        .expect("start multiplexed flood");
    let fbody = Bytes::try_frames(BURST, 0, Compression::Plain, 0).expect("frame flood messages");
    assert_eq!(
        client.try_send_all(flood, &fbody).expect("gRPC DATA"),
        fbody.len(),
        "gRPC DATA write stalled"
    );
    let probe = client
        .streams()
        .headers()
        .request(
            Fairness::try_headers(CHECK).expect("field fixture"),
            Boundary::More,
        )
        .expect("start multiplexed probe");
    let mut pbody = Vec::new();
    Bytes::try_frame(Compression::Plain, PROBE, &mut pbody).expect("frame probe message");
    assert_eq!(
        client.try_send_all(probe, &pbody).expect("gRPC DATA"),
        pbody.len(),
        "gRPC DATA write stalled"
    );
    client.try_flush(&socket).expect("write frames");

    harness
        .run(
            move |context, listener| {
                let trace = Trace::default();
                let settings = Settings::new(bind, Limits::default());
                let bank = Bank::try_new(settings.connections.count(), settings.limits)
                    .map_err(ServeError::Bank)?;
                let retired = settings.try_serve_on(
                    Application::new(Fairness {
                            trace: &trace,
                            first: false,
                        }, &bank),
                    context,
                    listener,
                    |cause| panic!("{cause:?}"),
                )
                    .expect("gRPC readiness bank");
                let events = trace.events.take();
                assert!(matches!(events.as_slice(), [Event::Probe(seen), Event::Done(total)] if *seen < BURST && *total == BURST), "unfair or repeated events: {events:?}");
                assert_eq!(trace.flood.get(), BURST, "flood callback count");
                assert!(retired.is_empty(), "retirement: {retired:?}");
                Ok::<(), ServeError>(())
            },
            move |_| {
                let ids = [flood, probe];
                let mut bodies = [Vec::new(), Vec::new()];
                let mut done = [false, false];
                let mut input = [0; 4096];
                while !done.iter().all(|done| *done) {
                    let read = socket.read(&mut input).expect("read replies");
                    assert_ne!(read, 0, "replies closed before terminal statuses");
                    client
                        .ingress()
                        .ingest(&input[..read])
                        .expect("reply frames");
                    assert_replies(&mut client, &ids, &mut bodies, &mut done);
                    client.try_flush(&socket).expect("write frames");
                }
                assert!(bodies[0].is_empty());
                let msgs = Bytes::try_messages(&bodies[1]).expect("probe reply messages");
                assert_eq!(msgs.len(), 1);
                assert_eq!(msgs[0], PROBE);
            },
        )
        .expect("gRPC multiplexed semantic E2E");
}
