use dope::core::driver::Seed;
use sark_core::http::{field::metadata::block::Response, payload::compress::dynamic::hash};
use sark_h2::conn::{
    config::{self, Config, capacity::Encoder},
    machine::Connection,
};

#[test]
fn retains_custom_capacity() {
    let config = config::Validated::new(Config {
        hpack_encoder: Encoder {
            table: 1024,
            ..Default::default()
        },
        ..Default::default()
    })
    .expect("validated client configuration");
    let seed = Seed::acquire().expect("seed");
    let conn: Connection<Response> = config
        .open_seeded(hash::Seed::new(&seed))
        .expect("client connection");
    assert_eq!(conn.protocol().encoder().capacity(), 1024);
}
