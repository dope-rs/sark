pub mod common;

use std::ops::ControlFlow;

use common::{
    capacity::{RESPONSE_OK, RETAINED_BODY, Upload},
    protocol::{Session, conn::Control, session::Frame},
    retain::Release,
};
use o3::buffer::{Residency as _, hold, pool::Pool, storage::Shared};
use sark_core::{life::mode::Observed, manifold::stream::Boundary};
use sark_h2::{
    conn::{
        config::{Config, Settings},
        event::Event,
        machine::streams::Writer,
    },
    frame::numbers::ErrorCode,
};

#[test]
fn retires_rejected_data() {
    for expected in [ErrorCode::FlowControl, ErrorCode::Cancel] {
        let (_, mut server, id) = Upload::new(Config {
            local_settings: Settings {
                initial_window_size: 1,
                ..Settings::DEFAULT
            },
            ..Config::default()
        })
        .try_connect()
        .expect("upload");
        server
            .egress()
            .respond(id, RESPONSE_OK, Boundary::More)
            .expect("response");
        server.consume(usize::MAX);
        let credit = server.state().flow().send_window();
        let mut bytes = Vec::with_capacity(256);
        bytes.extend_from_slice(&RETAINED_BODY);
        let body = Shared::try_from(&mut bytes).expect("body owner");
        let key = server
            .state()
            .streams()
            .get(id)
            .map(|(key, _)| key)
            .expect("active stream");
        for _ in 0..2 {
            let sent = {
                let mut retained = body.try_clone().expect("retained body");
                Writer::try_parts(server.egress(), key, &[], &mut retained, 0, Boundary::More)
                    .expect("retained body")
            };
            assert!(matches!(sent, ControlFlow::Continue(count) if count == RETAINED_BODY.len()));
        }
        let wire = if expected == ErrorCode::Cancel {
            Control::new(id.into_u32()).try_reset(expected)
        } else {
            Frame::new(id.into_u32(), &[]).try_padded(Boundary::More, 1)
        }
        .expect("reset input");
        let _ = server.ingress().ingest(&wire).expect("reset stream");
        let event = Session::new(&mut server)
            .try_event()
            .expect("decode reset")
            .expect("reset event");
        let (stream, error, retired) = match event {
            Event::StreamReset {
                stream_id: sid,
                error,
                retired: Some(retired),
                ..
            } => (sid, error, retired),
            _ => panic!("reset with retirement"),
        };
        assert_eq!(stream.id(), id);
        assert_eq!(error, expected);
        assert_eq!(
            retired.charge,
            hold::Charge::from_commit(2 * RETAINED_BODY.len(), 2 * body.resident(), 2)
        );
        assert!(server.state().flow().send_window() == credit);
        assert!(server.next_event().is_none());
    }
}

#[test]
fn releases_owner() {
    for cancel in [false, true] {
        let (_, mut server, id) = Upload::new(Config::default())
            .try_connect()
            .expect("upload");
        server
            .egress()
            .respond(id, RESPONSE_OK, Boundary::More)
            .expect("response");
        server.consume(usize::MAX);
        let credit = server.state().flow().send_window();
        let pool = Pool::try_new(1, RETAINED_BODY.len()).expect("body pool");
        let mut slot = pool.acquire().expect("body slot");
        slot.try_append(&RETAINED_BODY).expect("body fits").commit();
        let body = slot.freeze().into_shared();
        let charge = hold::Charge::from_owner(body.len(), body.resident());
        let key = server
            .state()
            .streams()
            .get(id)
            .map(|(key, _)| key)
            .expect("active stream");
        let sent = {
            let mut retained = body.try_clone().expect("retained body");
            Writer::try_parts(server.egress(), key, &[], &mut retained, 0, Boundary::More)
                .expect("retained body")
        };
        assert!(matches!(sent, ControlFlow::Continue(count) if count == RETAINED_BODY.len()));
        drop(body);

        if cancel {
            server.egress().cancel(key, ErrorCode::Cancel);
        } else {
            let mut mode = Observed::new(Release {
                pool: &pool,
                stream: id,
                charge,
                count: 0,
            });
            server.egress().clear((), &mut mode);
            assert_eq!(mode.observer().count, 1);
        }
        assert_eq!(pool.available(), 1);
        assert!(server.state().flow().send_window() == credit);
    }
}
