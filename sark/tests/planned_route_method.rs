pub mod common;

use std::iter;

use common::router::{ProbeRouter, ProbeRouterHead};
use sark_core::{
    decode::{Decode, HeadError},
    manifold::stream::Boundary,
};
use sark_h2::{
    ClientRole, ServerRole,
    conn::{
        config::{Config, Validated},
        event::Event,
        machine::Connection,
    },
};
use sark_http::field;

#[test]
fn misses_valid_method() {
    let router = ProbeRouter::new();
    for method in [b"GET".as_slice(), b"FROB"] {
        let mut client = Connection::<ClientRole>::try_new().expect("client");
        let mut server: Connection<ServerRole, <ProbeRouter as Decode<'_>>::Plan> =
            Validated::new(Config::default())
                .expect("server configuration")
                .open()
                .expect("server");
        let fields = [
            field::Entry::pseudo(
                field::Pseudo::Method,
                field::Value::try_bytes(method).expect("method"),
            ),
            field::Entry::pseudo(
                field::Pseudo::Scheme,
                field::Value::try_bytes(b"https").expect("scheme"),
            ),
            field::Entry::pseudo(
                field::Pseudo::Authority,
                field::Value::try_bytes(b"example.test").expect("authority"),
            ),
            field::Entry::pseudo(
                field::Pseudo::Path,
                field::Value::try_bytes(b"/probe").expect("path"),
            ),
        ];
        client
            .streams()
            .headers()
            .request(fields, Boundary::End)
            .expect("request");
        server
            .ingress()
            .ingest(client.output().0)
            .expect("request ingress");
        let head = iter::from_fn(|| server.ingress().poll_event())
            .find_map(|event| match event {
                Event::Head { head, .. } => Some(head),
                _ => None,
            })
            .expect("admitted native head");
        assert!(matches!(router.try_head(head), Err(HeadError::NotFound)));
    }
}

#[test]
fn admitted_content_length() {
    let router = ProbeRouter::new();
    let mut client = Connection::<ClientRole>::try_new().expect("client");
    let mut server: Connection<ServerRole, <ProbeRouter as Decode<'_>>::Plan> =
        Validated::new(Config::default())
            .expect("server configuration")
            .open()
            .expect("server");
    let fields = [
        field::Entry::pseudo(
            field::Pseudo::Method,
            field::Value::try_bytes(b"POST").expect("method"),
        ),
        field::Entry::pseudo(
            field::Pseudo::Scheme,
            field::Value::try_bytes(b"https").expect("scheme"),
        ),
        field::Entry::pseudo(
            field::Pseudo::Authority,
            field::Value::try_bytes(b"example.test").expect("authority"),
        ),
        field::Entry::pseudo(
            field::Pseudo::Path,
            field::Value::try_bytes(b"/probe").expect("path"),
        ),
        field::Entry::new(
            field::Lower::try_bytes(b"content-length").expect("name"),
            field::Value::try_bytes(b"7, 7").expect("length"),
        ),
        field::Entry::new(
            field::Lower::try_bytes(b"content-length").expect("name"),
            field::Value::try_bytes(b"07").expect("length"),
        ),
    ];
    client
        .streams()
        .headers()
        .request(fields, Boundary::More)
        .expect("request");
    server
        .ingress()
        .ingest(client.output().0)
        .expect("request ingress");
    let head = iter::from_fn(|| server.ingress().poll_event())
        .find_map(|event| match event {
            Event::Head { head, .. } => Some(head),
            _ => None,
        })
        .expect("admitted native head");
    assert!(matches!(
        router.try_head(head),
        Ok(ProbeRouterHead::R0000(_, Some(7)))
    ));
}
