use sark_http::field::metadata::block;
pub mod common;

use dope_quic::conn::life::options::{Config, Options};

use common::conn::bridge::Pair;
use sark_core::manifold::stream::Boundary;
use sark_h3::{link::Flush, manifold::Session};

#[test]
fn empty_payload_transfer() {
    let mut client = Config::from(Pair::try_config().expect("transport options"));
    client.streams.max_send_resident = 64;
    let client = Options::try_from(client).expect("resident budget");
    let Pair { mut client, .. } =
        Pair::try_with(Pair::try_config().expect("server options"), client)
            .expect("connected peers");
    let mut h3 = Session::<_, block::Response>::new().expect("HTTP/3 session");
    client.access(|mut scope| {
        let target = h3.egress().open_scope(&mut scope).expect("request stream");
        let empty = Vec::with_capacity(64);
        let resident = empty.capacity();
        h3.send()
            .bind(target)
            .expect("request owner")
            .owned(empty, Boundary::More)
            .expect("empty DATA frame");
        assert_eq!(h3.h3().resident_len(), resident);
        assert!(matches!(
            h3.egress()
                .flush_scope(&mut scope)
                .expect("empty DATA flush"),
            Flush::Drained
        ));
    });
    assert_eq!(h3.h3().resident_len(), 0);
    let send = client.view().send();
    assert_eq!(send.resident(), 0);
    assert_eq!(send.charge().wire_bytes, 2);
}
