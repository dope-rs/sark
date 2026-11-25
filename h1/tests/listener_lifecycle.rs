pub mod common;

use std::{cell::Cell, net::Shutdown, time::Instant};

use common::{
    app::{App, Facts, PREFIX},
    session::handoffs,
};
use dope::core::driver::route::{FrameworkTag, KeyTag, Tag, kind};
use dope::core::driver::route::table::conn::Capacity;
use dope::core::io::socket::{Backlog, option};
use dope::manifold::app::Host;
use dope::manifold::app::env::Bundle;
use dope::manifold::network::listener::{Listener, config};
use dope::manifold::network::wire::{Identity, domain};
use dope::manifold::timing::Throughput;
use dope::manifold::network::connection::egress;
use dope::net::tcp;
use dope_test::{
    alloc::Tracker,
    fibers,
    harness::{
        GUARD,
        peer::{self, Peer},
        signals::{Gate, Progress as _},
    },
    reclaim,
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn rejected_suffix_reclaims_unpublished_output() {
    check_listener(false, 1, b"D", 2);
}

#[test]
fn closes_and_retries() {
    for (early, flights, reject) in [
        (false, 1, false),
        (true, 1, false),
        (false, 0, false),
        (true, 0, false),
        (false, 1, true),
        (false, 0, true),
    ] {
        check_listener(early, flights, if reject { b"C" } else { b"AB" }, 1);
    }
}

fn check_listener(early: bool, flights: usize, input: &[u8], peers: u8) {
    type Env = Bundle<tcp::Tcp, Identity, Throughput>;
    let bound = input == b"C";
    let rejected = input != b"AB";
    let facts = Facts::default();
    let reason =
        b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec();
    let config = config::Prepared {
            connections: Capacity::fixed::<2>(),
            per_ip: None,
            direct_flights: flights.into(),
            bind: ([127, 0, 0, 1], 0).into(),
            backlog: Backlog::fixed::<8>(),
            stream: Default::default(),
            transport: Default::default(),
            egress: if input == b"D" {
                dope::net::link::egress::Config::shared(dope::net::link::egress::Credit::fixed::<0, 0>())
            } else {
                dope::net::link::egress::Config::default()
            },
        };
    let layout = dope::core::driver::settings::claim::Needs::from_tree(
        &dope::manifold::network::listener::topology::Layout::<KeyTag<0>, dope::manifold::app::receive::Coupled>::new(config.connections()),
    ).and_then(|needs| needs.resolve::<Throughput>()).expect("listener layout");
    let mut reports =
        reclaim::Reports::<1>::new(layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    let mut done = Default::default();
    dope_test::scope::Driver::new(layout).run(
        (),
        dope_test::scope::Run::new(|_, mut session| {
            let install = dope::manifold::network::listener::Install::<KeyTag<0>, Env, _>::new(
                config, domain::Local::new(Identity),
            );
            let hash = dope::runtime::random::HashState::new(
                &session.driver(), dope::manifold::network::listener::Domain::for_listener(0),
            );
            let prepared = install.prepare(hash, &mut session.driver()).expect("listener preparation");
            let watch = dope::manifold::network::listener::Watch::new();
            let native = prepared.build(App {
            reason: &reason,
            facts: &facts,
            close_early: early,
        }, &watch, &mut session.driver()).expect("listener build");
            let result = session.with_quiesce(&mut done, Host::new(native), GUARD, |mut app| {
                            let addr = app.inspect(Host::manifold, |server| {
                                Listener::local_addr(server.get_ref())
                            });
                            for closed in 1..=peers {
                                Peer::at(addr)
                                    .with(
                                        |socket| {
                                            socket.write_all(input).expect("listener operation");
                                            socket
                                                .shutdown(Shutdown::Write)
                                                .expect("listener operation");
                                            let mut reply = Vec::new();
                                            socket
                                                .read_to_end(&mut reply)
                                                .expect("listener operation");
                                            reply
                                        },
                                        |peer| {
                                            assert_eq!(
                                                fibers::TEST
                                                    .try_wait(
                                                        &mut app,
                                                        &facts.closed,
                                                        closed.into()
                                                    )
                                                    .expect("listener progress"),
                                                fibers::Wait::Reached
                                            );
                                            let reply = peer.finish().expect("listener operation");
                                            if rejected {
                                                assert!(reply.is_empty());
                                            } else {
                                                assert_eq!(&reply[..PREFIX.len()], PREFIX);
                                                assert_eq!(&reply[PREFIX.len()..], reason);
                                            }
                                        },
                                    )
                                    .expect("listener operation");
                            }
                        
            });
            assert!(watch.error().is_none(), "listener accept");
            result.as_ref().map_err(|error| error.cause()).expect("listener session");
        }),
        |event| reports.push(event),
        |result| { result.as_ref().map_err(|error| error.cause()).expect("driver retirement"); },
    );
    assert_eq!(facts.closed.hits(), u32::from(peers));
    let peers = usize::from(peers);
    assert_eq!(facts.routed.get(), peers);
    assert_eq!(facts.rejected.get(), peers);
    if rejected {
        assert_eq!(facts.permits.get(), 0);
        assert_eq!(facts.deferred.get(), 0);
        assert_eq!(facts.committed.get(), 0);
    } else {
        assert!(facts.permits.get() > 0);
        assert!(facts.deferred.get() > 0);
        assert_eq!(facts.committed.get(), peers);
    }
    assert_eq!(facts.failure.get().is_some(), bound);
    assert_eq!(facts.output.get().is_some(), !bound);
    assert_eq!(facts.released.get(), peers);
    let bounded = usize::from(bound) * peers;
    assert_eq!(
        facts.checks.each_ref().map(Cell::get),
        [
            facts.deferred.get(),
            facts.committed.get(),
            peers,
            bounded,
            bounded,
            bounded,
            peers,
        ]
    );
    assert!(
        reports.events().expect("valid reclamation").is_empty(),
        "{reports:?}"
    );
}

#[test]
fn switch_moves_tail_once() {
    type Env = Bundle<tcp::Tcp, Identity, Throughput>;

    let sent = Gate::new();
    let moved = Gate::new();
    let closed = Gate::new();
    let raw = Cell::new(Vec::new());
    let owner = Cell::new(None);

    let send_buf = (option::Buffer::try_from(1024)).expect("socket send buffer");
    let config = config::Prepared {
        connections: Capacity::fixed::<4>(),
        per_ip: None,
        direct_flights: 1.into(),
        bind: ([127, 0, 0, 1], 0).into(),
        backlog: Backlog::fixed::<128>(),
        stream: tcp::StreamConfig {
            send_buffer_size: Some(send_buf),
            no_delay: Some(option::Switch::On),
            ..Default::default()
        },
        transport: Default::default(),
        egress: Default::default(),
    };
    let layout = dope::core::driver::settings::claim::Needs::from_tree(
        &dope::manifold::network::listener::topology::Layout::<KeyTag<0>, dope::manifold::app::receive::Gated>::new(config.connections()),
    ).and_then(|needs| needs.resolve::<Throughput>()).expect("listener layout");
    let mut reports =
        reclaim::Reports::<1>::new(layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    let mut done = Default::default();
    dope_test::scope::Driver::new(layout).run(
        (),
        dope_test::scope::Run::new(|_, mut session| {
            let install = dope::manifold::network::listener::Install::<KeyTag<0>, Env, _>::new(
                config, domain::Local::new(Identity),
            );
            let hash = dope::runtime::random::HashState::new(
                &session.driver(), dope::manifold::network::listener::Domain::for_listener(0),
            );
            let prepared = install.prepare(hash, &mut session.driver()).expect("listener preparation");
            let watch = dope::manifold::network::listener::Watch::new();
            let native = prepared.build(handoffs::App {
                sent: sent.clone(), moved: moved.clone(), closed: closed.clone(),
                raw: &raw, owner: &owner,
            }, &watch, &mut session.driver()).expect("listener build");
            let result = session.with_quiesce(&mut done, Host::new(native), GUARD, |mut app| {
                            let addr = app.inspect(Host::manifold, |server| {
                                Listener::local_addr(server.get_ref())
                            });
                            let socket = Peer::at(addr).try_connect().expect("handoff peer");
                            socket.read_wait(Some(GUARD)).expect("read deadline");
                            socket.write_wait(Some(GUARD)).expect("write deadline");
                            socket.write_all(b"Rtail").expect("listener operation");
                            assert_eq!(
                                fibers::TEST
                                    .try_wait(&mut app, &sent, 1)
                                    .expect("listener progress"),
                                fibers::Wait::Reached
                            );
                            assert_eq!(moved.hits(), 0, "send progress forged a commit");
                            assert_eq!(owner.get(), None);
                            socket.write_all(b"later").expect("listener operation");
                            socket
                                .shutdown(Shutdown::Write)
                                .expect("listener operation");
                            socket.nonblock(true);
                            let deadline = Instant::now() + GUARD;
                            let mut reply = Vec::new();
                            loop {
                                match socket.read_to_end(&mut reply) {
                                    Ok(_) => break,
                                    Err(peer::Error::Syscall(error))
                                        if error.is_block() || error.is_intr() => {}
                                    Err(error) => panic!("listener operation: {error:?}"),
                                }
                                let remaining = deadline
                                    .checked_duration_since(Instant::now())
                                    .expect("listener deadline");
                                fibers::Harness::new(remaining)
                                    .try_run(&mut app, fibers::Yield::new())
                                    .expect("listener progress");
                            }
                            assert_eq!(
                                fibers::TEST
                                    .try_wait(&mut app, &moved, 1)
                                    .expect("listener progress"),
                                fibers::Wait::Reached
                            );
                            assert_eq!(
                                fibers::TEST
                                    .try_wait(&mut app, &closed, 1)
                                    .expect("listener progress"),
                                fibers::Wait::Reached
                            );
                            assert_eq!(reply.as_slice(), handoffs::SWITCH_BYTES.as_slice());
                            assert_eq!(owner.get(), Some(7));
                            assert_eq!(raw.take().as_slice(), b"taillater");
                        
            });
            assert!(watch.error().is_none(), "listener accept");
            result.as_ref().map_err(|error| error.cause()).expect("listener session");
        }),
        |event| reports.push(event),
        |result| { result.as_ref().map_err(|error| error.cause()).expect("driver retirement"); },
    );
    assert!(
        reports.events().expect("valid reclamation").is_empty(),
        "unexpected reclaimed server operations: {reports:?}"
    );
    assert_eq!((sent.hits(), moved.hits(), closed.hits()), (1, 1, 1));
}
