use dope::core::{Backend, dope_sys::io::socket::option::Source as _};
use dope_test::harness::peer::Error;
pub mod common;

use std::{
    io::{Read, Write},
    net::TcpStream,
    thread,
    time::{Duration, Instant},
};

use crate::common::{
    route::{
        chunked::{peer, wire::Request},
        glue::storage::{self, GlobalBudgetApp, MixedStorageApp},
    },
    server::{MAX_CONNECTIONS, Plan, Retained},
};

#[test]
fn heterogeneous_routes() {
    let (pair, plan) = Plan::isolated().expect("isolated listener");
    pair.run(
        |context, listener| {
            Retained::default().serve::<MixedStorageApp>(plan, context, listener, MAX_CONNECTIONS)
        },
        |bind| {
            for (path, expected) in [
                ("/narrow", "narrow"),
                ("/wide", "wide"),
                ("/stream", "stream"),
            ] {
                let mut stream = TcpStream::connect(bind).expect("connect");
                stream
                    .write_all(&Request::new(path).get())
                    .expect("write route request");
                let mut response = String::new();
                stream
                    .read_to_string(&mut response)
                    .expect("read route response");
                assert!(response.contains("200 OK"), "{path}: {response}");
                assert!(response.contains(expected), "{path}: {response}");
            }
        },
    )
    .expect("retained server");
}

#[test]
fn quota_is_reusable() {
    let (pair, plan) = Plan::isolated().expect("isolated listener");
    pair.run(
        |context, listener| {
            Retained::default().serve::<GlobalBudgetApp>(plan, context, listener, 1)
        },
        |bind| {
            {
                let mut held = TcpStream::connect(bind).expect("connect held task");
                held.set_nodelay(true).expect("configure held task socket");
                held.write_all(storage::HELD)
                    .expect("write held task request");

                let mut quick = TcpStream::connect(bind).expect("connect blocked quick request");
                quick
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .expect("set blocked quick deadline");
                quick
                    .write_all(storage::QUICK)
                    .expect("write blocked quick request");
                let mut response = String::new();
                quick
                    .read_to_string(&mut response)
                    .expect("read blocked quick response");
                assert!(response.contains("503"), "response: {response}");

                let mut stream = TcpStream::connect(bind).expect("connect blocked stream request");
                stream
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .expect("set blocked stream deadline");
                stream
                    .write_all(storage::STREAM)
                    .expect("write blocked stream request");
                let mut response = String::new();
                stream
                    .read_to_string(&mut response)
                    .expect("read blocked stream response");
                assert!(response.contains("503"), "response: {response}");

                for (json, status) in [("{}", 400), (r#"{"value":"ok"}"#, 503)] {
                    let mut request = peer::Peer::try_connect(bind).expect("JSON peer");
                    assert_eq!(
                        request
                            .try_exchange(&Request::new("/json").fixed(json.as_bytes()))
                            .expect("JSON rejection")
                            .0,
                        status,
                    );
                }

                Backend::reset::<Error>(held).expect("reset held task connection");
            }

            let deadline = Instant::now() + Duration::from_secs(2);
            loop {
                let mut retry = TcpStream::connect(bind).expect("connect retry request");
                retry
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .expect("set retry deadline");
                retry
                    .write_all(storage::STREAM)
                    .expect("write retry request");
                let mut response = String::new();
                retry
                    .read_to_string(&mut response)
                    .expect("read retry response");
                if response.contains("200 OK") {
                    assert!(response.contains("stream"), "response: {response}");
                    break;
                }
                assert!(response.contains("503"), "response: {response}");
                assert!(
                    Instant::now() < deadline,
                    "closed task did not return its global admission slot",
                );
                thread::sleep(Duration::from_millis(10));
            }
        },
    )
    .expect("retained server");
}
