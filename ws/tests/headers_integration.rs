use dope::{core::dope_sys::thread, runtime::process};
use dope_test::reclaim;
use std::{io::Read, net::TcpListener, str};

use common::{
    app,
    client::{Goal, Probe},
    upgrade::OWNED_HEADERS,
};
use sark_http::field;
use sark_ws::{client, client::headers};

pub mod common;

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
fn config_rejects_injection() {
    use client::{Config, Error};
    let endpoint = |host| Config::new(host, "/ws").expect("endpoint");
    let invalid = field::Error::InvalidByte { index: 1, byte: 0 };
    assert!(matches!(
        endpoint("127.0.0.1").user_agent("a\0b"),
        Err(Error::Agent(error)) if error == invalid
    ));
    assert!(matches!(
        endpoint("127.0.0.1").with_header("X-Probe", "a\0b"),
        Err(Error::Header(headers::Error::Value(error))) if error == invalid
    ));

    let host = "safe.example\r\nX-Injected: yes";
    let second = "/ws\r\n\r\nGET /second";
    assert!(matches!(Config::new(host, "/ws"), Err(Error::Target(_))));
    assert!(matches!(
        endpoint("safe.example").with_host(host),
        Err(Error::Target(_))
    ));
    for path in [
        "/ws HTTP/1.1\r\nHost: injected.example",
        second,
        "https://other.example/ws",
        "*",
    ] {
        assert!(matches!(
            Config::new("safe.example", path),
            Err(Error::Origin(_))
        ));
    }
    assert!(matches!(
        endpoint("safe.example").with_path(second),
        Err(Error::Origin(_))
    ));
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
