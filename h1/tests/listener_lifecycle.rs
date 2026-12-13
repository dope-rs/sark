pub mod common;

use std::{cell::Cell, net::Shutdown, time::Instant};

use common::{
    Probe as _, Yield,
    app::{App, Facts, PADDED, PREFIX},
    session::handoffs,
};
use dope::core::driver::route::{FrameworkTag, KeyTag, Tag, kind};
use dope::core::driver::storage::Value;
use dope::core::driver::{route::table::conn::Capacity, settings::claim::Needs};
use dope::core::executor::session::PROPAGATE;
use dope::core::io::socket::{Backlog, option};
use dope::manifold::app::{env::Bundle, receive};
use dope::manifold::network::listener::{
    Domain, Listener, Watch, config,
    topology::{Install, Layout},
};
use dope::manifold::network::wire::Identity;
use dope::manifold::timing::Throughput;
use dope::{
    net::{link::egress, tcp},
    runtime::random::HashState,
};
use dope_test::{
    alloc::Tracker,
    harness::{
        Executor, GUARD,
        peer::{self, Peer},
        signals::Progress as _,
    },
    turn,
};
use sark_h1::switch;
use sark_http::h1::switch::Kind;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

type Env = Bundle<tcp::Tcp, Identity, Throughput>;

#[test]
fn finishes_outputs() {
    for (early, flights, input, peers) in [
        (false, 1usize, b"D".as_slice(), 2u8),
        (false, 1, b"O".as_slice(), 1),
        (false, 1, b"P".as_slice(), 1),
        (false, 1, b"AB".as_slice(), 1),
        (true, 1, b"AB".as_slice(), 1),
        (false, 0, b"AB".as_slice(), 1),
        (true, 0, b"AB".as_slice(), 1),
        (false, 1, b"C".as_slice(), 1),
        (false, 0, b"C".as_slice(), 1),
    ] {
        let bound = input == b"C";
        let rejected = bound || input == b"D";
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
                egress::Config::shared(egress::Credit::fixed::<0, 0>())
            } else {
                egress::Config::default()
            },
        };
        let layout = Needs::from_tree(&Layout::<
            KeyTag<0>,
            receive::Delivery<receive::Borrowed, false, true>,
        >::new(config.connections()))
        .and_then(|needs| needs.resolve::<Throughput>())
        .expect("listener layout");
        Executor::stored(
            layout,
            Value::new((reason.as_slice(), &facts)),
            [<FrameworkTag<kind::Any> as Tag>::ROUTE],
            |storage, session, domains, seed| {
                let &(reason, facts) = storage.pinned().get_ref();
                let install = Install::<KeyTag<0>, Env, _>::new(config, Identity);
                let hash = HashState::new(session.driver(), Domain::for_listener(0));
                let prepared = install
                    .prepare(hash, session.driver(), seed.split().1.split().1.rank::<0>())
                    .expect("listener preparation");
                let watch = Watch::new();
                let native = prepared
                    .build(
                        App {
                            reason,
                            facts,
                            close_early: early,
                        },
                        &watch,
                        session.driver(),
                        domains,
                    )
                    .expect("listener build");
                let result = PROPAGATE.run(session, native, GUARD, |app| {
                    let addr = Listener::local_addr(app.inspect().get_ref());
                    for closed in 1..=peers {
                        Peer::at(addr)
                            .with(
                                |socket| {
                                    socket.write_all(input).expect("listener operation");
                                    socket
                                        .shutdown(Shutdown::Write)
                                        .expect("listener operation");
                                    Peer::try_read_all(socket).expect("read response")
                                },
                                |peer| {
                                    turn::TEST
                                        .try_wait(app, &facts.closed.handle(), closed.into())
                                        .expect("listener progress");
                                    let reply = peer.finish().expect("listener operation");
                                    if rejected {
                                        assert!(reply.is_empty());
                                    } else {
                                        assert_eq!(&reply[..PREFIX.len()], PREFIX);
                                        let mut tail = &reply[PREFIX.len()..];
                                        if input == b"P" {
                                            tail = tail.strip_prefix(PADDED).expect("padded reply");
                                        }
                                        assert_eq!(tail, reason);
                                    }
                                },
                            )
                            .expect("listener operation");
                    }
                });
                assert!(watch.error().is_none(), "listener accept");
                result
                    .as_ref()
                    .map_err(|error| error.cause())
                    .expect("listener session");
            },
        );
        assert_eq!(facts.closed.handle().hits(), u32::from(peers));
        let peers = usize::from(peers);
        assert!(facts.error.take().is_none(), "listener observation");
        assert_eq!(facts.routed.get(), peers);
        assert_eq!(facts.rejected.get(), peers);
        let [deferred, commits, closed, reject, measured, failed, retired] =
            facts.checks.each_ref().map(Cell::get);
        if rejected {
            assert_eq!((facts.permits.get(), deferred, commits), (0, 0, 0));
        } else {
            assert!(facts.permits.get() > 0);
            assert!(deferred > 0);
            assert_eq!(commits, peers);
        }
        assert_eq!(facts.failure.get().is_some(), bound);
        assert_eq!(facts.output.get().is_some(), !bound);
        assert_eq!([closed, retired], [peers; 2]);
        assert_eq!([reject, measured, failed], [usize::from(bound) * peers; 3]);
    }
}

#[test]
fn switch_moves_tail_once() {
    let facts = handoffs::Facts::default();

    let send_buf = option::Buffer::try_from(1024).expect("socket send buffer");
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
    let layout = Needs::from_tree(&Layout::<
        KeyTag<0>,
        receive::Delivery<receive::Borrowed, true, true>,
    >::new(config.connections()))
    .and_then(|needs| needs.resolve::<Throughput>())
    .expect("listener layout");
    Executor::stored(
        layout,
        Value::new(&facts),
        [<FrameworkTag<kind::Any> as Tag>::ROUTE],
        |storage, session, domains, seed| {
            let facts = *storage.pinned().get_ref();
            let install = Install::<KeyTag<0>, Env, _>::new(config, Identity);
            let hash = HashState::new(session.driver(), Domain::for_listener(0));
            let prepared = install
                .prepare(hash, session.driver(), seed.split().1.split().1.rank::<0>())
                .expect("listener preparation");
            let watch = Watch::new();
            let native = prepared
                .build(facts, &watch, session.driver(), domains)
                .expect("listener build");
            let result = PROPAGATE.run(session, native, GUARD, |app| {
                let addr = Listener::local_addr(app.inspect().get_ref());
                let socket = Peer::at(addr).try_connect().expect("handoff peer");
                socket.read_wait(Some(GUARD)).expect("read deadline");
                socket.write_wait(Some(GUARD)).expect("write deadline");
                socket.write_all(b"Rtail").expect("listener operation");
                let ready = turn::TEST.try_wait(app, &facts.sent.handle(), 1);
                assert!(facts.error.take().is_none(), "handoff callback failure");
                ready.expect("listener progress");
                assert_eq!(
                    facts.moved.handle().hits(),
                    0,
                    "send progress forged a commit"
                );
                assert_eq!(facts.owner.get(), None);
                socket.write_all(b"later").expect("listener operation");
                socket
                    .shutdown(Shutdown::Write)
                    .expect("listener operation");
                socket.nonblock(true);
                let deadline = Instant::now() + GUARD;
                let mut reply = Vec::new();
                loop {
                    let result = socket.read_to_end(&mut reply);
                    if !matches!(&result, Err(peer::Error::Syscall(error))
                        if error.is_block() || error.is_intr())
                    {
                        result.expect("listener operation");
                        break;
                    }
                    let left = deadline
                        .checked_duration_since(Instant::now())
                        .expect("listener deadline");
                    turn::Harness::new(left)
                        .try_run(app, Yield::new())
                        .expect("listener progress");
                }
                for gate in [&facts.moved, &facts.closed] {
                    turn::TEST
                        .try_wait(app, &gate.handle(), 1)
                        .expect("listener progress");
                }
                assert_eq!(reply.as_slice(), handoffs::SWITCH_BYTES.as_slice());
                assert!(facts.error.take().is_none(), "handoff callback failure");
                assert_eq!(facts.owner.get(), Some(7));
                assert_eq!(facts.raw_owner.get(), Some(7));
                assert_eq!(facts.raw.take().as_slice(), b"taillater");
            });
            assert!(watch.error().is_none(), "listener accept");
            result
                .as_ref()
                .map_err(|error| error.cause())
                .expect("listener session");
        },
    );
    for gate in [&facts.sent, &facts.moved, &facts.closed] {
        assert_eq!(gate.handle().hits(), 1);
    }
}

#[test]
fn empty_suffix_rejection() {
    use o3::{base::cell::region, buffer::resident};
    use sark_core::duplex::machine;
    use sark_h1::{pump::Tail, switch::Engine};
    use sark_ws::server::Session;

    region::Seed::scope(&mut resident::Domain::new(), |seed, domain| {
        let budget = domain.try_budget(0, seed).expect("empty budget").any();
        let mut engine = switch::Enabled::default();
        let raw = machine::Machine::new(Session::standard(handoffs::RejectCopy));
        engine
            .try_stage(switch::Transition::new(Kind::Upgrade, raw))
            .map_err(|error| error.mode())
            .expect("stage");
        let suffix = Tail::Handoff {
            staged: (),
            range: 1..1,
        };
        let receive::Outcome::Failed(cause) =
            suffix.handoff(&mut engine, &handoffs::RejectCopy, &budget)
        else {
            unreachable!("accepted")
        };
        assert_eq!(cause, receive::Failure::Hold(handoffs::COPY_ERROR));
        let raw = engine.staged_mut().expect("still staged");
        assert!(matches!(raw.access(), machine::Access::Vacant(())));
    });
}
