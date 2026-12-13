use dope::{core::dope_sys::thread, runtime::process};
use dope_test::reclaim;
use std::{io::Read, net::TcpListener, str, time::Duration};

use crate::common::support::ws::{
    OWNED_HEADERS, app,
    client::{Failure, Goal, Probe},
};
use sark_ws::{client, client::headers};

#[test]
fn owned_names_are_reserved() {
    for (index, owned) in OWNED_HEADERS
        .into_iter()
        .chain(["content-length", "transfer-encoding"])
        .enumerate()
    {
        let config = client::Config::new("127.0.0.1", "/ws").expect("endpoint");
        let result = config.with_header(owned.to_ascii_uppercase(), "shadow");
        assert!(matches!(
            result,
            Err(client::Error::Header(headers::Error::Reserved { index: found }))
                if found == index
        ));
    }
}

#[test]
fn handshake_error_survives() -> Result<(), Failure> {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind peer");
    let address = listener.local_addr().expect("peer address");
    let peer = move || {
        let (mut stream, _) = listener.accept().expect("accept client");
        stream
            .set_read_timeout(Some(Duration::from_secs(3)))
            .expect("read timeout");
        assert_eq!(stream.read(&mut [0; 1]).expect("closed handshake"), 0);
    };
    thread::Join::scope(peer, process::STACK, |_| {
        let config = client::Config::new("localhost", "/");
        let config = config.expect("endpoint");
        let probe = Probe::new(address, config)
            .with_headers(vec![("X-Large".into(), "x".repeat(16 * 1024))]);
        let probe = probe.expect("headers");
        let mut retired = reclaim::Events::default();
        let seen = probe.run(Goal::Close, &mut retired)?;
        retired.assert_stop();
        assert!(matches!(
            seen.close(),
            Some(client::CloseReason::Handshake(client::Error::Header(
                headers::Error::Length {
                    additional: 16384,
                    maximum: 16384,
                    ..
                }
            )))
        ));
        Ok::<_, Failure>(())
    })
    .expect("peer")?;
    Ok(())
}

#[test]
fn owned_headers_are_unique() {
    let mut retired = reclaim::Events(Vec::new());
    {
        let sock = TcpListener::bind("127.0.0.1:0").expect("bind handshake probe");
        let addr = sock.local_addr().expect("handshake probe address");
        let req = thread::Join::scope(
            move || {
                let (mut stream, _) = sock.accept().expect("accept handshake probe");
                let req = app::Upgrade::new(&stream).try_open().expect("upgrade");
                while stream.read(&mut [0; 64]).expect("client close") != 0 {}
                req
            },
            process::STACK,
            |join| {
                let config = {
                    let agent = String::from("sark\tcafé");
                    let name = String::from("X-Configured");
                    let value = String::from("config");
                    client::Config::new("[::1]:443", "/ws/%2F?q=%0D%0A")
                        .expect("endpoint")
                        .user_agent(agent.as_str())
                        .expect("agent")
                        .with_header(name.as_str(), value.as_str())
                        .expect("header")
                        .with_header("X-Removed", "gone")
                        .expect("header")
                };
                Probe::new(addr, config)
                    .with_headers(vec![("X-Dynamic".into(), "handler".into())])
                    .expect("headers")
                    .omit(vec!["x-removed".into()])
                    .run(Goal::Open, &mut retired)
                    .expect("opening handshake");
                join.finish()
            },
        )
        .expect("handshake probe");
        let req = str::from_utf8(&req).expect("ASCII handshake request");
        assert!(req.starts_with("GET /ws/%2F?q=%0D%0A HTTP/1.1\r\nHost: [::1]:443\r\n"));
        assert!(req.contains("\r\nUser-Agent: sark\tcafé\r\n"));
        assert!(!req.contains("\r\nX-Removed:"));
        let mut seen = [0; OWNED_HEADERS.len() + 2];
        for (name, value) in req.lines().filter_map(|line| line.split_once(':')) {
            let pos = match name {
                "X-Configured" if value.trim() == "config" => OWNED_HEADERS.len(),
                "X-Dynamic" if value.trim() == "handler" => OWNED_HEADERS.len() + 1,
                _ => {
                    let Some(index) = OWNED_HEADERS
                        .iter()
                        .position(|k| name.eq_ignore_ascii_case(k))
                    else {
                        continue;
                    };
                    index
                }
            };
            seen[pos] += 1;
        }
        assert_eq!(seen, [1; OWNED_HEADERS.len() + 2]);
    };
    retired.assert_stops();
}
