pub mod common;

use std::time::{Duration, Instant};

use dope_quic::{
    conn::{life::options, stream::resident},
    errors::Code,
};
use sark_h3::{
    conn::{event::Event, io::Step, options::Config},
    manifold::Session,
};
use sark_http::field::metadata::block;

use crate::common::conn::bridge::Pair;

#[test]
fn reset_credit_after_reuse() {
    let mut accept = options::Config::from(Pair::try_config().expect("server options"));
    accept.path.params = accept
        .path
        .params
        .to_builder()
        .bidi_count(1025)
        .try_build()
        .expect("one stream past ordinal wrap");
    let mut connect = options::Config::from(Pair::try_config().expect("client options"));
    connect.streams.local_bidi = 1025;
    let Pair {
        mut server,
        mut client,
        mut space,
    } = Pair::try_with(
        options::Options::try_from(accept).expect("server limits"),
        options::Options::try_from(connect).expect("client limits"),
    )
    .expect("QUIC pair");
    let mut config = Config::default();
    config.streams.capacity = 1;
    config.ingress.retained_bytes = 4;
    let mut h3 = Session::<_, block::Plan>::with_config(config).expect("one receive row");
    let (first, next) = client.access(|mut scope| {
        let first = scope.sender().open_bidi().expect("first stream").id();
        for _ in 1..1024 {
            scope.sender().open_bidi().expect("intervening ordinal");
        }
        let next = scope.sender().open_bidi().expect("wrapping stream").id();
        (first, next)
    });
    assert_eq!(next.number(), first.number() + 1024);
    let code = Code::from_u16(42);
    let mut now = Instant::now();
    for (id, prefix, settle) in [
        (first, Some(&[1, 9, 0][..]), None),
        (first, None, None),
        (next, Some(&[1, 9, 0, 0][..]), Some((first, 3))),
        (next, None, Some((next, 4))),
    ] {
        client.access(|mut scope| {
            let send = scope.registry().resolve_send(id).expect("request");
            match prefix {
                Some(bytes) => scope.sender().send(send, bytes).expect("partial HEADERS"),
                None => scope.sender().reset(send, code, &mut ()).expect("reset"),
            }
        });
        now = client.view().send_at(now + Duration::from_millis(1));
        Pair::try_send(&mut space, &mut client, &mut server, now).expect("request transfer");
        Pair::try_receive(&mut h3, &mut server).expect("receive on the only H3 row");
        if let Some((owner, debt)) = settle {
            server.access(|mut scope| {
                let event = h3
                    .ingress()
                    .consume(&mut scope, |event| {
                        matches!(event, Event::Reset { stream_id, error_code, released, .. }
                            if *stream_id == owner && *error_code == code && *released == debt)
                    })
                    .expect("reconcile the original stream credit");
                assert!(matches!(event, Step::Item(true)));
                if owner == first {
                    let live = scope.registry().handle(next).expect("replacement");
                    assert!(matches!(
                        live.try_attach(&mut scope),
                        Ok(resident::Attach::Present)
                    ));
                }
            });
        }
    }
}
