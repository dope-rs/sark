pub mod common;

use std::pin::Pin;

use common::{
    capacity::POST,
    protocol::{conn::Controls, session::Frame},
    retain::Frames,
};
use dope_test::alloc::Tracker;
use o3::{
    base::cell::region,
    buffer::{pool::Pool, resident, storage},
};
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    ClientRole, ServerRole,
    conn::{
        config::{Config, Validated, capacity},
        event::Event,
        machine::Connection,
    },
    frame::Ack,
};
use sark_http::field::metadata::section::rules;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn scoped_retains_payload() {
    for (len, controls) in [(8, false), (12, false), (8192, false), (8, true)] {
        let mut domain = resident::Domain::new();
        region::Token::scope_pinned(Pin::new(&mut domain), |token, domain| {
            let budget = domain
                .get_mut()
                .try_budget(if controls { 25 } else { len }, token.proof())
                .expect("final payload and control prefix budget");
            let mut client = Connection::<ClientRole>::try_new().expect("client");
            let stream = client
                .streams()
                .headers()
                .request(POST, Boundary::More)
                .expect("request");
            let plan = Validated::new(Config {
                payload_capacity: capacity::Payload::new(1, 1).expect("one retained payload"),
                ..Config::default()
            })
            .expect("server config");
            let mut server: Connection<
                ServerRole,
                rules::RetainRaw,
                storage::Shared<resident::State<'_>>,
            > = plan.open().expect("server");
            server
                .ingress()
                .ingest_owned(storage::Shared::<resident::State<'_>>::from(
                    storage::Shared::try_copy(client.output().0).expect("request owner"),
                ))
                .expect("request head");
            while server.ingress().poll_event().is_some() {}
            server.transfer().drain(usize::MAX);

            let record = stream.record(None);
            let payload = &record[9..9 + len];
            let frame = Frame::new(stream.into_u32(), payload);
            let mut wire = Controls::new(Ack::Complete)
                .try_settings(&[])
                .expect("SETTINGS ACK");
            if controls {
                let ping = Controls::new(Ack::Complete)
                    .try_ping(Default::default())
                    .expect("ping fixture");
                wire.extend_from_slice(&ping);
                wire.extend_from_slice(&frame.try_padded(Boundary::More, 2).expect("padded DATA"));
                wire.extend_from_slice(&ping);
            } else {
                wire.extend_from_slice(&frame.try_data(Boundary::More).expect("DATA"));
            }
            let pool = Pool::try_new(1, 16_384).expect("receive owner");
            let owner = pool
                .try_copy(&wire)
                .expect("wire fits owner")
                .expect("receive owner is vacant")
                .into_shared();
            let pointer = owner
                .as_ref()
                .as_ptr()
                .wrapping_add(if controls { 36 } else { 18 });
            let before = (
                server.status().flow().recv_window().value(),
                server
                    .status()
                    .streams()
                    .get(stream)
                    .map(|(_, value)| value.recv_window())
                    .expect("stream window")
                    .value(),
            );
            let mut consumed = 0;
            let (result, allocs) = Tracker::count(|| {
                server
                    .ingress()
                    .borrow_scope(&owner, &budget, &mut consumed)
            });
            result.expect("retain the final DATA range within budget");
            assert_eq!(consumed, wire.len());
            assert!(matches!(
                server.ingress().poll_event(),
                Some(Event::SettingsAck)
            ));
            let shared = len == 8192;
            if controls {
                assert!(allocs <= 3, "two controls and one DATA copy");
                assert!(matches!(
                    server.ingress().poll_event(),
                    Some(Event::Ping {
                        ack: Ack::Complete,
                        ..
                    })
                ));
            } else {
                assert_eq!(allocs, usize::from(!shared));
            }
            let data = match server.ingress().poll_event() {
                Some(Event::Data {
                    data,
                    boundary: Boundary::More,
                    ..
                }) => Some(data),
                _ => None,
            }
            .expect("one retained DATA event");
            assert_eq!(data.contiguous(), Some(payload));
            assert_eq!(
                data.contiguous().expect("contiguous DATA").as_ptr() == pointer,
                shared
            );
            assert_eq!(budget.resident(), if shared { 0 } else { len });
            let debit = (len + if controls { 3 } else { 0 }) as i32;
            assert_eq!(
                (
                    server.status().flow().recv_window().value(),
                    server
                        .status()
                        .streams()
                        .get(stream)
                        .map(|(_, value)| value.recv_window())
                        .expect("stream window")
                        .value(),
                ),
                (before.0 - debit, before.1 - debit)
            );
            if controls {
                assert!(matches!(
                    server.ingress().poll_event(),
                    Some(Event::Ping {
                        ack: Ack::Complete,
                        ..
                    })
                ));
            }
            assert!(server.ingress().poll_event().is_none());
            drop(owner);
            assert_eq!(pool.available(), usize::from(!shared));
            drop(data);
            assert_eq!(pool.available(), 1);
            assert_eq!(budget.resident(), 0);
        });
    }
}
