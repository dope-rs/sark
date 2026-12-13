pub mod common;

use std::num::NonZero;

use common::{
    capacity::Fragments,
    hpack::{Fields, MALFORMED_DROPPED},
    protocol::{Session, rules::Stable},
};
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    conn::{
        config::{Config, Validated},
        machine::Connection,
    },
    hpack::encode::{Encoder, Mode},
    stream::Id,
};
use sark_http::field::metadata::{
    block::Plan,
    section::rules::{Policy, RetainRaw},
};

#[test]
fn rejects_malformed_values() {
    for (mode, capacity, split) in [
        (Mode::Plain, 0, false),
        (Mode::Shortest, 0, true),
        (Mode::Plain, 4096, false),
    ] {
        malformed::<Stable>(mode, capacity, split);
    }
    malformed::<RetainRaw>(Mode::Shortest, 4096, false);
}

fn malformed<P: Policy>(mode: Mode, capacity: usize, split: bool) {
    let mut conn: Connection<Plan, P> = Validated::new(Config::default())
        .expect("configuration")
        .open()
        .expect("connection");
    Session::new(&mut conn).try_prime().expect("preface");
    let mut encoder = Encoder::try_new(capacity).expect("encoder");
    encoder.set_mode(mode);
    for number in [1, 3] {
        let id = Id::new(number).expect("stream");
        let block = Fields::new(&MALFORMED_DROPPED)
            .try_with(&mut encoder)
            .expect("HPACK");
        let chunk = if split { 1 } else { block.len() };
        for wire in Fragments::new(id, Boundary::End, &block)
            .try_split(NonZero::new(chunk).expect("fragment"))
            .expect("frames")
        {
            let _ = conn
                .ingress()
                .ingest(&wire)
                .expect("reject malformed request");
        }
        assert!(conn.state().streams().get(id).is_none());
        assert!(conn.next_event().is_none());
    }
}
