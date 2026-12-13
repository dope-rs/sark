pub mod common;

use std::{
    convert::Infallible,
    io::{ErrorKind, Read, Write},
    os::unix::net::UnixStream,
    thread,
    time::Duration,
};

use common::{
    client::Shutdown,
    route::keep::{KeepAliveDispatch, LARGE_STATIC_BODY},
    server::Plan,
};
use dope::{
    core::{
        driver::route::{KeyTag, table::conn::Capacity},
        io::socket::{self, Backlog, option::Buffer},
    },
    manifold::network::listener::{config::Prepared, native},
    net::unix::{StreamConfig, Unix},
};
use dope_test::harness::{GUARD, server::Pair, support::file::Directory};
use sark_fiber::{Config, Throughput, server::Place};
use sark_h1::server::listener;

#[test]
fn unix_generated_request() {
    let root = Directory::try_new("h1", |result| result.expect("socket directory cleanup"))
        .expect("socket directory");
    let path = root.path().join("listener");
    let bind = socket::Unix::from_path(&path).expect("Unix address");
    Pair::new(&path)
        .execute(
            move |context| {
                let listener = Prepared {
                    bind,
                    connections: Capacity::fixed::<1>(),
                    per_ip: (),
                    direct_flights: Default::default(),
                    backlog: Backlog::fixed::<1>(),
                    stream: StreamConfig {
                        send_buffer_size: Some(Buffer::try_from(4096_usize).expect("send buffer")),
                        ..Default::default()
                    },
                    transport: (),
                    egress: Default::default(),
                };
                let plan = listener::Config::<KeyTag<0>, Throughput, native::Fixed, Unix>::new(
                    listener, GUARD,
                )
                .plan::<KeyTag<1>>()
                .with_bound(bind.listen().expect("Unix listener"));
                let mut reports = Plan::try_reports(&plan).expect("reclaim reports");
                let mut place = Place::default();
                let _done = place
                    .run::<KeepAliveDispatch, _, _, _>(
                        plan,
                        context,
                        (),
                        Config::new(1),
                        &mut reports,
                    )
                    .map_err(Plan::failure)
                    .expect("generated H1 server");
                Shutdown.try_observe(reports).expect("reclamation");
                Ok::<_, Infallible>(())
            },
            |path| {
                let mut socket = UnixStream::connect(path).expect("Unix peer");
                socket
                    .set_write_timeout(Some(GUARD))
                    .expect("write timeout");
                let pause = Duration::from_millis(20);
                socket
                    .set_read_timeout(Some(pause))
                    .expect("partial head timeout");
                socket
                    .write_all(b"GET /large-static HTTP/1.1\r\nHo")
                    .expect("partial request");
                let mut wire = vec![0];
                let error = socket.read(&mut wire).err().expect("incomplete head");
                assert!(matches!(
                    error.kind(),
                    ErrorKind::WouldBlock | ErrorKind::TimedOut
                ));
                socket.set_read_timeout(Some(GUARD)).expect("read timeout");
                socket
                    .write_all(b"st: x\r\nConnection: close\r\n\r\n")
                    .expect("complete request");
                socket.read_exact(&mut wire).expect("response started");
                thread::sleep(pause);
                socket
                    .take(65_536)
                    .read_to_end(&mut wire)
                    .expect("response EOF");
                let response = str::from_utf8(&wire).expect("ASCII response");
                let (head, body) = response.split_once("\r\n\r\n").expect("response head");
                assert!(head.starts_with("HTTP/1.1 200 OK\r\n"));
                assert!(head.lines().any(|line| line == "Connection: close"));
                assert!(
                    head.lines()
                        .any(|line| line == "content-encoding: identity")
                );
                assert_eq!(body.as_bytes(), LARGE_STATIC_BODY);
            },
        )
        .expect("generated Unix listener");
}
