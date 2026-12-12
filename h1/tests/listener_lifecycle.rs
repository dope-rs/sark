use dope::core::executor::{Build as _, session::PROPAGATE};
pub mod common;

use std::{cell::Cell, net::Shutdown, time::Instant};

use common::{
    app::{App, Facts, PADDED, PREFIX},
    session::handoffs,
};
use dope::core::driver::route::{FrameworkTag, KeyTag, Tag, kind};
use dope::core::driver::storage::{Loan, Value};
use dope::core::driver::{route::table::conn::Capacity, settings::claim::Needs};
use dope::core::io::socket::{Backlog, option};
use dope::manifold::app::{env::Bundle, receive};
use dope::manifold::network::listener::{Domain, Install, Listener, Watch, config, topology::Layout};
use dope::manifold::network::wire::Identity;
use dope::manifold::timing::Throughput;
use dope::{
    net::{link::egress, tcp},
    runtime::random::HashState,
};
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
use sark_h1::switch;
use sark_http::h1::switch::Kind;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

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
        type Env = Bundle<tcp::Tcp, Identity, Throughput>;
        let bound = input == b"C";
        let rejected = input == b"C" || input == b"D";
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
        let mut reports =
            reclaim::Reports::<1>::new(layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
        let mut place = Default::default();
        ().try_build(layout, &mut place)
            .map_err(|cause| format!("{:?}", cause.kind()))
            .expect("listener driver")
            .run(
                Value::new((reason.as_slice(), &facts)),
                (),
                |(), storage: Loan<'_, '_, '_, Value<(&[u8], &Facts)>>, session, domains, seed| {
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
                                        let mut reply = Vec::new();
                                        socket.read_to_end(&mut reply).expect("listener operation");
                                        reply
                                    },
                                    |peer| {
                                        fibers::TEST
                                            .try_wait(app, &facts.closed, closed.into())
                                            .expect("listener progress");
                                        let reply = peer.finish().expect("listener operation");
                                        if rejected {
                                            assert!(reply.is_empty());
                                        } else {
                                            assert_eq!(&reply[..PREFIX.len()], PREFIX);
                                            let mut tail = &reply[PREFIX.len()..];
                                            if input == b"P" {
                                                tail = tail
                                                    .strip_prefix(PADDED)
                                                    .expect("padded reply");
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
                &mut reports,
            )
            .map_err(|cause| format!("{:?}", cause.cause()))
            .expect("driver retirement");
        assert_eq!(facts.closed.hits(), u32::from(peers));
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
        reports.assert_empty();
    }
}

#[test]
fn switch_moves_tail_once() {
    type Env = Bundle<tcp::Tcp, Identity, Throughput>;

    let sent = Gate::new();
    let moved = Gate::new();
    let closed = Gate::new();
    let facts = handoffs::Facts::default();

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
    let layout = Needs::from_tree(&Layout::<
        KeyTag<0>,
        receive::Delivery<receive::Borrowed, true, true>,
    >::new(config.connections()))
    .and_then(|needs| needs.resolve::<Throughput>())
    .expect("listener layout");
    let mut reports = reclaim::Reports::<1>::new(layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    let mut place = Default::default();
    ().try_build(layout, &mut place)
        .map_err(|cause| format!("{:?}", cause.kind()))
        .expect("listener driver")
        .run(
            Value::new(&facts),
            (),
            |(), storage: Loan<'_, '_, '_, Value<&handoffs::Facts>>, session, domains, seed| {
                let facts = *storage.pinned().get_ref();
                let install = Install::<KeyTag<0>, Env, _>::new(config, Identity);
                let hash = HashState::new(session.driver(), Domain::for_listener(0));
                let prepared = install
                    .prepare(hash, session.driver(), seed.split().1.split().1.rank::<0>())
                    .expect("listener preparation");
                let watch = Watch::new();
                let native = prepared
                    .build(
                        handoffs::App {
                            sent: sent.clone(),
                            moved: moved.clone(),
                            closed: closed.clone(),
                            facts,
                        },
                        &watch,
                        session.driver(),
                        domains,
                    )
                    .expect("listener build");
                let result = PROPAGATE.run(session, native, GUARD, |app| {
                    let addr = Listener::local_addr(app.inspect().get_ref());
                    let socket = Peer::at(addr).try_connect().expect("handoff peer");
                    socket.read_wait(Some(GUARD)).expect("read deadline");
                    socket.write_wait(Some(GUARD)).expect("write deadline");
                    socket.write_all(b"Rtail").expect("listener operation");
                    let ready = fibers::TEST.try_wait(app, &sent, 1);
                    let error = facts.error.take();
                    assert!(error.is_none(), "handoff callback failure");
                    ready.expect("listener progress");
                    assert_eq!(facts.first.get(), Some(b'R'));
                    assert!(!facts.replaced.get());
                    assert_eq!(moved.hits(), 0, "send progress forged a commit");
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
                        fibers::Harness::new(left)
                            .try_run(app, fibers::Yield::new())
                            .expect("listener progress");
                    }
                    fibers::TEST
                        .try_wait(app, &moved, 1)
                        .expect("listener progress");
                    fibers::TEST
                        .try_wait(app, &closed, 1)
                        .expect("listener progress");
                    assert_eq!(reply.as_slice(), handoffs::SWITCH_BYTES.as_slice());
                    let error = facts.error.take();
                    assert!(error.is_none(), "handoff callback failure");
                    assert_eq!(facts.mode.get(), Some(switch::Mode::Raw(Kind::Connect,)));
                    assert_eq!(facts.owner.get(), Some(7));
                    assert_eq!(facts.raw_owner.get(), Some(Ok(7)));
                    assert_eq!(facts.raw.take().as_slice(), b"taillater");
                });
                assert!(watch.error().is_none(), "listener accept");
                result
                    .as_ref()
                    .map_err(|error| error.cause())
                    .expect("listener session");
            },
            &mut reports,
        )
        .map_err(|cause| format!("{:?}", cause.cause()))
        .expect("driver retirement");
    reports.assert_empty();
    assert_eq!((sent.hits(), moved.hits(), closed.hits()), (1, 1, 1));
}
