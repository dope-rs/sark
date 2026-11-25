pub mod common;

use std::{cell::Cell, pin::Pin};

use common::{
    headers::GET,
    protocol::conn::{Control, Controls},
    response::{self, Once},
};
use o3::{
    base::cell::region,
    buffer::{pool::Pool, resident},
};
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    ClientRole,
    conn::machine::Connection,
    frame::{Ack, numbers::{ErrorCode, SettingId}},
    server::{service::Route, sync::{Conn, Endpoint}},
};

#[test]
fn resident_response_survives_pressure_and_reclaims() {
    for len in [13, 4096] {
        for reset in [false, true] {
            let mut domain = resident::Domain::new();
            region::Token::scope_pinned(Pin::new(&mut domain), |token, domain| {
                let calls = Cell::new(0);
                let pool = Pool::try_new(1, len).expect("one response owner");
                let body = pool.try_copy(&vec![b'x'; len]).expect("body fits")
                    .expect("vacant owner").into_shared();
                let plan = response::plan();
                let budget = domain.get_mut().try_budget(plan.resident_len(), token.proof())
                    .expect("ingress capacity");
                let endpoint = Endpoint::try_new(Route::new(Once {
                    body: Cell::new(Some(body)), calls: &calls,
                }), plan).expect("endpoint");
                let mut server = Conn::try_new(&endpoint).expect("server");
                server.ingress().try_bind(budget).expect("ingress budget");
                let mut client = Connection::<ClientRole>::try_new().expect("client");
                let stream = client.streams().headers().request(GET, Boundary::End)
                    .expect("request");
                server.ingress().ingest(client.output().first()).expect("request input");
                server.ingress().ingest(
                    &Controls::new(Ack::Required)
                        .try_settings(&[(SettingId::InitialWindowSize as u16, 0)])
                        .expect("closed stream window"),
                ).expect("peer settings");
                server.transfer().drain(usize::MAX);
                server.drain_events();
                assert_eq!(calls.get(), 1);
                assert_eq!(pool.available(), 0);
                let before = (
                    server.output().len(),
                    server.status().send_window(),
                    server.status().send_for(stream),
                );
                server.pump();
                assert!(before == (
                    server.output().len(),
                    server.status().send_window(),
                    server.status().send_for(stream),
                ));
                assert_eq!(pool.available(), 0);

                if reset {
                    server.ingress().ingest(
                        &Control::new(stream.into_u32()).try_reset(ErrorCode::Cancel)
                            .expect("peer reset"),
                    ).expect("reset input");
                    server.drain_events();
                    assert!(server.status().stream_key(stream).is_none());
                } else {
                    server.close();
                }
                assert_eq!(pool.available(), 1);
                assert_eq!(calls.get(), 1);
            });
        }
    }
}
