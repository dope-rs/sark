use dope::core::random;
use sark_h2::{
    ClientRole,
    conn::{
        config::{self, Config, capacity::Encoder},
        machine::Connection,
    },
};
use sark_http::payload::compress::dynamic::hash;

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
    let seed = random::Seed::acquire().expect("seed");
    let conn: Connection<ClientRole> = config
        .open_seeded(hash::Seed::new(&seed))
        .expect("client connection");
    assert_eq!(conn.encoder().capacity(), 1024);
}
