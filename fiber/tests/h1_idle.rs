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
    server::{DATE_UPDATER_ID, HTTP_LISTENER_ID, MAX_CONNECTIONS, Plan},
};
use dope::{
    core::{
        driver::route::KeyTag,
        executor::{session::PROPAGATE, task::PollFn},
        io::socket::Listener,
    },
    manifold::{
        network::{
            listener::{Domain, Watch},
            wire,
        },
        timing::interval::Interval,
    },
    runtime::random::HashState,
};
use sark_core::life::mode;
use sark_fiber::Config;
use sark_h1::server::{deadline::policies, run};

const HEAD: Duration = Duration::from_secs(10);
const IDLE: Duration = Duration::from_secs(60);
const TICK: Duration = Duration::from_millis(1);
const WALL: Duration = Duration::from_secs(5);
const SETTLE: usize = 256;
const PING: &[u8] = b"GET /ping HTTP/1.1\r\nHost: local\r\n\r\n";

struct Stage<'a> {
    pump: &'a mut dyn FnMut(Duration, &mut dyn FnMut() -> bool),
    events: &'a Cell<Vec<&'static str>>,
    socket: TcpStream,
}

impl Stage<'_> {
    fn count(&self, name: &str) -> usize {
        let events = self.events.take();
        let hits = events.iter().filter(|event| **event == name).count();
        self.events.set(events);
        hits
    }

    fn until(&mut self, at: Duration, name: &str, hits: usize) {
        let events = self.events;
        (self.pump)(at, &mut || {
            let seen = events.take();
            let done = seen.iter().filter(|event| **event == name).count() >= hits;
            events.set(seen);
            done
        });
    }

    fn settle(&mut self, at: Duration) {
        let mut turns = 0;
        (self.pump)(at, &mut || {
            turns += 1;
            turns > SETTLE
        });
    }

    fn open(&mut self, at: Duration) {
        self.settle(at);
        assert_eq!(self.count("session-closed"), 0, "open at {at:?}");
    }

    fn closed(&mut self, at: Duration) {
        self.until(at, "session-closed", 1);
        self.settle(at);
    }

    fn ping(&mut self, at: Duration, serial: usize) {
        self.socket.write_all(PING).expect("request");
        self.until(at, "exchange-retired", serial);
        self.settle(at);
        let mut response = [0; 512];
        let read = self.socket.read(&mut response).expect("response");
        assert!(response[..read].starts_with(b"HTTP/1.1 200 "), "{serial}");
        assert!(response[..read].ends_with(b"pong"), "{serial}");
    }

    fn tail(&mut self) -> Vec<u8> {
        let mut rest = Vec::new();
        self.socket.read_to_end(&mut rest).expect("orderly close");
        rest
    }

    fn pending(&mut self) {
        self.socket.set_nonblocking(true).expect("nonblocking");
        let mut byte = [0];
        let outcome = self.socket.read(&mut byte);
        assert!(
            matches!(&outcome, Err(cause) if cause.kind() == ErrorKind::WouldBlock),
            "{outcome:?}",
        );
        self.socket.set_nonblocking(false).expect("blocking");
    }
}

fn serve<D>(policy: D, script: impl FnOnce(&mut Stage<'_>))
where
    D: for<'d> policies::Policy<'d, KeyTag<HTTP_LISTENER_ID>>,
{
    let listener = Listener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).expect("listener");
    let address = listener.local_addr();
    let (plan, clock, layout) = Plan::new(address, HEAD)
        .build()
        .with_bound(listener)
        .policy(policy)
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
                    let socket = TcpStream::connect(address).expect("connect");
                    socket.set_read_timeout(Some(WALL)).expect("read deadline");
                    let mut pump = |offset: Duration, done: &mut dyn FnMut() -> bool| {
                        let at = start.try_add(offset).expect("injected time");
                        app.drive(
                            (at, WALL),
                            PollFn::new(|context| {
                                if done() {
                                    return Poll::Ready(());
                                }
                                context.wake();
                                Poll::Pending
                            }),
                        )
                        .expect("server turn");
                    };
                    let mut stage = Stage {
                        pump: &mut pump,
                        events: &events,
                        socket,
                    };
                    stage.until(Duration::ZERO, "session-opened", 1);
                    script(&mut stage);
                })
                .expect("runtime");
        })
        .expect("topology");
    assert_eq!(audits.get(), None);
}

#[test]
fn silent_connection_closes() {
    serve(policies::Input, |stage| {
        stage.open(IDLE - TICK);
        stage.pending();
        stage.closed(IDLE);
        assert_eq!(stage.tail(), b"");
    });
}

#[test]
fn idle_keepalive_closes() {
    let served = Duration::from_secs(7);
    serve(policies::Input, |stage| {
        stage.ping(served, 1);
        stage.open(served + IDLE - TICK);
        stage.pending();
        stage.closed(served + IDLE);
        assert_eq!(stage.tail(), b"");
    });
}

#[test]
fn activity_rearms_idle() {
    let first = IDLE - TICK;
    let second = first + IDLE - TICK;
    serve(policies::Input, |stage| {
        stage.ping(first, 1);
        stage.ping(second, 2);
        stage.open(second + IDLE - TICK);
        stage.closed(second + IDLE);
        assert_eq!(stage.tail(), b"");
    });
}

#[test]
fn partial_head() {
    let began = Duration::from_secs(3);
    serve(policies::Input, |stage| {
        stage.socket.write_all(&PING[..9]).expect("partial head");
        stage.open(began);
        stage.open(began + HEAD - TICK);
        stage.closed(began + HEAD);
        assert_eq!(stage.tail(), b"");
    });
}
