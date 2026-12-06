use common::server;
use common::server::MAX_CONNECTIONS;
use dope_tls::tls::endpoint;
use sark_fiber::server::Serve as _;
use std::cell::Cell;
use std::convert::Infallible;
pub mod common;

use std::net::{Ipv4Addr, SocketAddr};

use common::{client::runtime::sockets, server::Plan, support};

fn check_plain(bind: SocketAddr) -> Result<(), sockets::Error> {
    let mut client = sockets::Plain::connect(bind)?;
    for _ in 0..2 {
        client.request("/hello", bind)?;
        let response = client.response()?;
        let reply = sockets::Response::try_parse(&response)?;
        assert_eq!((reply.status, reply.body), (200, b"hello".as_slice()));
    }
    Ok(())
}

fn check_tls(bind: SocketAddr) -> Result<(), sockets::Error> {
    let mut client = sockets::Tls::connect(
        bind,
        support::KEYS.try_client([]).expect("TLS client config"),
        Ipv4Addr::LOCALHOST.into(),
    )?;
    let body = b"discard only decrypted bytes";
    let head = format!(
        "POST /hello HTTP/1.1\r\nHost: {bind}\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    client.write(head.as_bytes())?;
    let response = client.response()?;
    let reply = sockets::Response::try_parse(&response)?;
    assert_eq!((reply.status, reply.body), (200, b"hello".as_slice()));
    let mut tail = body.to_vec();
    tail.extend_from_slice(format!("GET /hello HTTP/1.1\r\nHost: {bind}\r\n\r\n").as_bytes());
    client.write(&tail)?;
    let response = client.response()?;
    let reply = sockets::Response::try_parse(&response)?;
    assert_eq!((reply.status, reply.body), (200, b"hello".as_slice()));
    let chunks = 128;
    let head = format!(
        "POST /hello HTTP/1.1\r\nHost: {bind}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        sockets::UPLOAD_CHUNK.len() * chunks
    );
    client.write(head.as_bytes())?;
    let response = client.response()?;
    let reply = sockets::Response::try_parse(&response)?;
    assert_eq!((reply.status, reply.body), (200, b"hello".as_slice()));
    for _ in 0..chunks {
        client.write(&sockets::UPLOAD_CHUNK)?;
    }
    assert!(matches!(
        client.response(),
        Err(sockets::Error::Closed { buffered: 0 })
    ));
    drop(client);
    Ok(())
}

#[test]
fn https_streams_large_body() {
    let (pair, plan) = Plan::isolated().expect("isolated listener");
    pair.run(
        move |ready, listener| {
            let failures = Cell::new(Vec::new());
            let state = server::State(&failures);
            let wire = endpoint::Config::from(
                support::KEYS
                    .try_server([], None)
                    .expect("TLS server config"),
            );

            let mut reports = Plan::try_reports(&plan).expect("retirement plan");
            let _done = support::Routes::serve_with(
                plan.with_bound(listener),
                wire,
                ready,
                state,
                sark_fiber::Config::new(MAX_CONNECTIONS),
                &mut reports,
                crate::common::expect,
            );
            common::client::Shutdown
                .try_observe(reports)
                .expect("native reclamation");
            let failures = failures.into_inner();
            assert!(failures.is_empty(), "TLS failures: {failures:?}");
            Ok::<(), Infallible>(())
        },
        |bind| {
            let mut client = sockets::Tls::connect(
                bind,
                support::KEYS.try_client([]).expect("TLS client config"),
                Ipv4Addr::LOCALHOST.into(),
            )?;
            client.request("/big", bind)?;
            let response = client.response()?;
            let reply = sockets::Response::try_parse(&response)?;
            assert_eq!(reply.status, 200);
            assert_eq!(reply.body.len(), support::BIG_LEN);
            assert!(reply.body.iter().all(|&byte| byte == b'x'));
            drop(client);
            Ok::<_, sockets::Error>(())
        },
    )
    .expect("TLS streaming server")
    .expect("TLS large response");
}

#[test]
fn modes_reuse_connections() {
    let (pair, plan) = Plan::isolated().expect("isolated listener");
    pair.run_unbound(
        move |ready| {
            let failures = Cell::new(Vec::new());
            let state = server::State(&failures);

            let mut reports = Plan::try_reports(&plan).expect("retirement plan");
            let _done = support::Routes::serve(
                plan,
                ready,
                state,
                sark_fiber::Config::new(MAX_CONNECTIONS),
                &mut reports,
                crate::common::expect,
            );
            common::client::Shutdown
                .try_observe(reports)
                .expect("native reclamation");
            let failures = failures.into_inner();
            assert!(failures.is_empty(), "TLS failures: {failures:?}");
            Ok::<(), Infallible>(())
        },
        check_plain,
    )
    .expect("configured HTTP server")
    .expect("plain keepalive");

    let (pair, plan) = Plan::isolated().expect("isolated listener");
    pair.run(
        move |ready, listener| {
            let failures = Cell::new(Vec::new());
            let state = server::State(&failures);

            let mut reports = Plan::try_reports(&plan).expect("retirement plan");
            let _done = support::Routes::serve(
                plan.with_bound(listener),
                ready,
                state,
                sark_fiber::Config::new(MAX_CONNECTIONS),
                &mut reports,
                crate::common::expect,
            );
            common::client::Shutdown
                .try_observe(reports)
                .expect("native reclamation");
            let failures = failures.into_inner();
            assert!(failures.is_empty(), "TLS failures: {failures:?}");
            Ok::<(), Infallible>(())
        },
        check_plain,
    )
    .expect("bound HTTP server")
    .expect("plain keepalive");

    let (pair, plan) = Plan::isolated().expect("isolated listener");
    pair.run_unbound(
        move |ready| {
            let failures = Cell::new(Vec::new());
            let state = server::State(&failures);
            let wire = endpoint::Config::from(
                support::KEYS
                    .try_server([], None)
                    .expect("TLS server config"),
            );

            let mut reports = Plan::try_reports(&plan).expect("retirement plan");
            let _done = support::Routes::serve_with(
                plan,
                wire,
                ready,
                state,
                sark_fiber::Config::new(MAX_CONNECTIONS),
                &mut reports,
                crate::common::expect,
            );
            common::client::Shutdown
                .try_observe(reports)
                .expect("native reclamation");
            let failures = failures.into_inner();
            assert!(failures.is_empty(), "TLS failures: {failures:?}");
            Ok::<(), Infallible>(())
        },
        check_tls,
    )
    .expect("configured TLS server")
    .expect("TLS keepalive");

    let (pair, plan) = Plan::isolated().expect("isolated listener");
    pair.run(
        move |ready, listener| {
            let failures = Cell::new(Vec::new());
            let state = server::State(&failures);
            let wire = endpoint::Config::from(
                support::KEYS
                    .try_server([], None)
                    .expect("TLS server config"),
            );

            let mut reports = Plan::try_reports(&plan).expect("retirement plan");
            let _done = support::Routes::serve_with(
                plan.with_bound(listener),
                wire,
                ready,
                state,
                sark_fiber::Config::new(MAX_CONNECTIONS),
                &mut reports,
                crate::common::expect,
            );
            common::client::Shutdown
                .try_observe(reports)
                .expect("native reclamation");
            let failures = failures.into_inner();
            assert!(failures.is_empty(), "TLS failures: {failures:?}");
            Ok::<(), Infallible>(())
        },
        check_tls,
    )
    .expect("bound TLS server")
    .expect("TLS keepalive");
}
