pub mod common;

use std::{convert::Infallible, os::unix::net::UnixStream, time::Duration};

use common::h2::{
    apps::RETAINED_NAME,
    facts::{ROUTE, State},
    peer::Peer,
    server::{CONFIG, Request, Server},
    tls::RECEIVE,
};
use dope::{
    core::{
        driver::route::{KeyTag, table::conn::Capacity},
        io::socket::{self, Backlog},
        platform::thread::Join,
    },
    manifold::network::listener::config::Prepared,
    net::unix::Unix,
    runtime::process::{self, control},
};
use dope_test::harness::{GUARD, scenario::process::Deadline, support::file::Directory};
use sark_core::{life::mode, manifold::stream::Boundary};
use sark_h2::{conn::machine::Connection, server::runtime::Plan};
use sark_http::field::metadata::block::Response;

#[test]
fn unix_generated_task() {
    let root = Directory::try_new("h2", |result| result.expect("socket directory cleanup"))
        .expect("socket directory");
    let path = root.path().join("listener");
    let bind = socket::Unix::from_path(&path).expect("Unix address");
    Deadline::with(Duration::from_secs(30), |_| {
        let (main, worker) = control::Main::try_pair().expect("worker lifecycle");
        let serve = move || {
            worker.run(|context| {
                let plan = Plan::<KeyTag<ROUTE>, Unix>::new(
                    Prepared {
                        bind,
                        connections: Capacity::fixed::<1>(),
                        per_ip: (),
                        direct_flights: Default::default(),
                        backlog: Backlog::fixed::<1>(),
                        stream: Default::default(),
                        transport: (),
                        egress: Default::default(),
                    },
                    RECEIVE,
                    CONFIG,
                )
                .expect("H2 plan")
                .with_bound(bind.listen().expect("Unix listener"));
                Server::try_planned(context, plan, &State::default(), 8, mode::Disabled(()))
                    .expect("generated H2 server");
                Ok::<_, Infallible>(())
            })
        };
        let served = Join::scope(serve, process::STACK, |join| {
            let (ready, stopped) = main.run(GUARD, || {
                let mut socket = UnixStream::connect(&path).expect("Unix peer");
                socket.set_read_timeout(Some(GUARD)).expect("read timeout");
                socket
                    .set_write_timeout(Some(GUARD))
                    .expect("write timeout");
                let mut client = Connection::<Response>::try_new().expect("H2 client");
                let mut peer = Peer::new(&mut socket, &mut client);
                peer.try_settings().expect("H2 SETTINGS");
                let fields =
                    Request::new(b"/users/beta/teams/alpha/retained-header?q=request-query")
                        .try_named(RETAINED_NAME)
                        .expect("request headers");
                let stream = peer
                    .client
                    .egress()
                    .request(fields, Boundary::End)
                    .expect("H2 HEADERS");
                peer.try_flush().expect("send request");
                let (_, bodies) = peer.try_statuses(&[stream], b"200").expect("END_STREAM");
                assert_eq!(bodies[0], RETAINED_NAME);
            });
            ready.expect("H2 listener ready");
            stopped
                .expect("shutdown request")
                .wait_done(GUARD)
                .expect("shutdown");
            join.finish()
        })
        .expect("H2 worker");
        std::assert_matches!(served, control::Outcome::Done(()));
    })
    .expect("H2 Unix deadline");
}
