use dope_fiber::session::Drive as _;
pub mod common;

use dope_test::harness::Executor;
use std::{
    cell::Cell,
    io::{ErrorKind, Read, Write},
    net::{SocketAddr, TcpStream},
    task::Poll,
    time::Duration,
};

use common::{
    route::keep::{KeepAliveDispatch, events::Log},
    server::{DATE_UPDATER_ID, MAX_CONNECTIONS, Plan},
};
use dope::{
    core::{driver::route::KeyTag, executor::session::PROPAGATE, io::socket::Listener},
    manifold::{
        network::{
            listener::{Domain, Watch},
            wire,
        },
        timing::interval::Interval,
    },
    runtime::random::HashState,
};
use dope_fiber::task::PollFn;
use sark_core::life::mode;
use sark_fiber::Config;
use sark_h1::server::{deadline::policies, run};

const HEAD: Duration = Duration::from_secs(10);
const IDLE: Duration = Duration::from_secs(60);
const TICK: Duration = Duration::from_millis(1);
const WALL: Duration = Duration::from_secs(5);
const SETTLE: usize = 256;
const PING: &[u8] = b"GET /ping HTTP/1.1\r\nHost: local\r\n\r\n";

#[test]
fn input_deadlines() {
    let first = IDLE - TICK;
    let second = first + IDLE - TICK;
    for (pings, partial) in [
        ([].as_slice(), None),
        (&[Duration::from_secs(7)], None),
        (&[first, second], None),
        (&[], Some(Duration::from_secs(3))),
    ] {
        expire(pings, partial);
    }
}

fn expire(pings: &[Duration], partial: Option<Duration>) {
    let listener = Listener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).expect("listener");
    let address = listener.local_addr();
    let (plan, clock, layout) = Plan::new(address, HEAD)
        .build()
        .with_bound(listener)
        .policy(policies::Input)
        .prepare()
        .expect("plan");
    let mut reports = Plan::reports(layout);
    let events = Cell::new(Vec::new());
    let audits = Cell::new(None);
    let mut faults = Vec::new();
    Executor((), layout)
        .try_run(&mut reports, |session, domains, root| {
            let watch = Watch::new();
            let driver = session.driver();
            let (install, deadline) = plan.into_install(wire::Identity);
            let hash = HashState::new(driver, Domain::for_listener(0));
            let prepared = install
                .prepare(hash, driver, root.split().1.split().1.rank::<0>())
                .expect("listener storage");
            let app = KeepAliveDispatch::try_new(
                &(),
                Config::new(MAX_CONNECTIONS),
                mode::Observed::new(Log(&events, &audits, Cell::from_mut(&mut faults))),
                prepared.binding(driver.driver_ref()),
                deadline,
                &clock,
            )
            .expect("application");
            let listener = prepared
                .build(app, &watch, driver, domains)
                .expect("listener");
            let date =
                Interval::<KeyTag<DATE_UPDATER_ID>>::every_second(driver).expect("date interval");
            let start = driver.driver_ref().clock().now().into();
            let root = run::Root::new(listener, &clock, date);
            PROPAGATE
                .run(session, root, (start, WALL), |app| {
                    let mut socket = TcpStream::connect(address).expect("connect");
                    socket.set_read_timeout(Some(WALL)).expect("read deadline");
                    let mut seen = 0;
                    let mut pump = |offset: Duration, event: Option<&str>| {
                        let at = start.try_add(offset).expect("injected time");
                        let mut turns = 0;
                        app.drive(
                            (at, WALL),
                            PollFn::new(|context| {
                                let ready = if let Some(name) = event {
                                    let log = events.take();
                                    let found = log[seen..].contains(&name);
                                    seen = log.len();
                                    events.set(log);
                                    found
                                } else {
                                    turns += 1;
                                    turns > SETTLE
                                };
                                if ready {
                                    return Poll::Ready(());
                                }
                                context.wake();
                                Poll::Pending
                            }),
                        )
                        .expect("server turn");
                    };
                    let open = || {
                        let log = events.take();
                        assert!(!log.contains(&"session-closed"));
                        events.set(log);
                    };
                    pump(Duration::ZERO, Some("session-opened"));
                    for &at in pings {
                        socket.write_all(PING).expect("request");
                        pump(at, Some("exchange-retired"));
                        pump(at, None);
                        let mut response = [0; 512];
                        let read = socket.read(&mut response).expect("response");
                        assert!(response[..read].starts_with(b"HTTP/1.1 200 "));
                        assert!(response[..read].ends_with(b"pong"));
                    }
                    let deadline = if let Some(at) = partial {
                        socket.write_all(&PING[..9]).expect("partial head");
                        pump(at, None);
                        open();
                        at + HEAD
                    } else {
                        pings.last().copied().unwrap_or_default() + IDLE
                    };
                    pump(deadline - TICK, None);
                    open();
                    if partial.is_none() && pings.len() < 2 {
                        socket.set_nonblocking(true).expect("nonblocking");
                        let read = socket.read(&mut [0]);
                        assert!(matches!(read, Err(e) if e.kind() == ErrorKind::WouldBlock));
                        socket.set_nonblocking(false).expect("blocking");
                    }
                    pump(deadline, Some("session-closed"));
                    pump(deadline, None);
                    assert_eq!(socket.read(&mut [0]).expect("orderly close"), 0);
                })
                .expect("runtime");
        })
        .expect("topology");
    assert_eq!(audits.get(), None);
}
