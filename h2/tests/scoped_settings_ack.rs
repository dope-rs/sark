use sark_core::manifold::stream::Boundary;
pub mod common;

use std::pin::Pin;

use common::{
    capacity::POST,
    protocol::{Session, conn::Controls},
};
use o3::{
    base::cell::region,
    buffer::{pool::Pool, resident, storage, write::consume::Consume as _},
};
use sark_h2::{
    conn::{
        Error,
        config::{Config, Validated},
        event::Event,
        machine::Connection,
    },
    frame::{Ack, numbers::ParseError},
};
use sark_http::field::metadata::block::{Plan, Response};
use sark_http::field::metadata::section::rules;

#[test]
fn scoped_ack_pressure() {
    let mut domain = resident::Domain::new();
    region::Token::scope_pinned(Pin::new(&mut domain), |token, domain| {
        let budget = domain
            .get_mut()
            .try_budget(4096, token.proof())
            .expect("receive budget");
        let plan = Validated::new(Config::default()).expect("server config");
        let mut server: Connection<Plan, rules::RetainRaw, storage::Shared<resident::State<'_>>> =
            plan.open().expect("server");
        server.ingress().try_bind(budget).expect("bind receive");
        Session::new(&mut server).try_prime().expect("preface");
        let ping = Controls::new(Ack::Complete)
            .try_ping(Default::default())
            .expect("PING ACK");
        assert!(
            server
                .ingress()
                .ingest(&ping)
                .expect("pending ping")
                .is_ready()
        );
        let mut client = Connection::<Response>::try_new().expect("client");
        client.transfer().drain(usize::MAX);
        let stream = client
            .streams()
            .headers()
            .request(POST, Boundary::More)
            .expect("request");
        let mut wire = Controls::new(Ack::Complete)
            .try_settings(&[])
            .expect("SETTINGS ACK");
        wire.extend_from_slice(client.output().0);
        let pool = Pool::try_new(1, 16_384).expect("receive pool");
        let mut owner = pool
            .try_copy(&wire)
            .expect("wire fits receive")
            .expect("receive vacant")
            .into_shared();
        let mut consumed = 0;
        assert!(
            // SAFETY: the original server is bound to budget and both owners remain live.
            unsafe {
                server
                    .ingress()
                    .borrow_scope(&owner, &budget, &mut consumed)
            }
            .expect("pending ping leaves scoped input")
            .is_ready()
        );
        assert_eq!(consumed, 0);
        let ready = server.next_event().expect("pending ping");
        assert!(matches!(ready.get(), Event::Ping { .. }));
        ready.discard();
        assert!(
            // SAFETY: the same server, source and admitted budget remain live.
            unsafe {
                server
                    .ingress()
                    .borrow_scope(&owner, &budget, &mut consumed)
            }
            .expect("scoped settings ack")
            .is_ready()
        );
        assert_eq!(consumed, 9);
        let ready = server.next_event().expect("settings ack");
        assert!(matches!(ready.get(), Event::SettingsAck));
        ready.discard();
        owner.try_consume(consumed).expect("commit ACK prefix");
        // SAFETY: prefix consumption preserves the source owner and original bound server.
        let _ = unsafe {
            server
                .ingress()
                .borrow_scope(&owner, &budget, &mut consumed)
        }
        .expect("retry HEADERS");
        assert_eq!(consumed, wire.len() - 9);
        let ready = Session::new(&mut server)
            .try_next()
            .expect("decode input")
            .expect("pending result");
        assert!(matches!(*ready.get(), Event::Head { stream_id, .. } if stream_id.id() == stream));
        ready.discard();
        assert!(server.next_event().is_none());
        drop(owner);
        assert_eq!(pool.available(), 1);
        assert_eq!(budget.resident(), 0);
        for part in wire[..9].chunks(4) {
            let owner = storage::Shared::try_copy(part).expect("ACK fragment");
            // SAFETY: this fragment owner is live and the original server keeps its budget.
            let _ = unsafe {
                server
                    .ingress()
                    .borrow_scope(&owner, &budget, &mut consumed)
            }
            .expect("retained ACK fragments");
            assert_eq!(consumed, part.len());
        }
        let ready = Session::new(&mut server)
            .try_next()
            .expect("decode input")
            .expect("pending result");
        assert!(matches!(*ready.get(), Event::SettingsAck));
        ready.discard();
        assert!(server.next_event().is_none());
        let mut bad = wire[..9].to_vec();
        bad[2] = 6;
        bad.extend_from_slice(&[0; 6]);
        let owner = storage::Shared::try_copy(&bad).expect("invalid ACK owner");
        assert!(matches!(
            // SAFETY: invalid bytes do not change the live owner or original budget binding.
            unsafe {
                server
                    .ingress()
                    .borrow_scope(&owner, &budget, &mut consumed)
            },
            Err(Error::ParseError(ParseError::SettingsSize {
                actual: 6,
                ack: Ack::Complete,
            }))
        ));
    });
}
