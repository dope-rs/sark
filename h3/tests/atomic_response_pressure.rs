use crate::common::{atomic::Setup, conn::bridge::Pair};
use sark_http::field::metadata::block;

pub mod common;

use dope_quic::conn::life::options::{Config, Options};

use dope_quic::{conn::stream::SendOutcome, errors::Code, stream::send, wire::stream::Id};
use o3::buffer::hold;
use sark_core::manifold::stream::Boundary;
use sark_h3::{
    conn::{Error, io::Send, options},
    link::Flush,
    manifold::Session,
};

#[test]
fn reserves_critical_slot() {
    let mut conn = Setup::new(16, 1024, 1024)
        .try_build()
        .expect("egress configuration");
    for _ in 0..15 {
        Send::new(&mut conn)
            .owned(Id::ZERO, vec![0x41], Boundary::More)
            .expect("regular write fits reserved queue");
    }
    assert_eq!(
        Send::new(&mut conn).owned(Id::ZERO, vec![0x42], Boundary::More),
        Err(Error::QueueRegular {
            queued: 15,
            additional: 1,
            limit: 15,
        }),
        "regular output must not consume the critical slot"
    );

    let control = Id::new(3).expect("control stream");
    conn.control()
        .open(control)
        .expect("critical lane remains admissible");
    for expected in [control, Id::ZERO] {
        let write = conn
            .events()
            .poll_write()
            .expect("write queue")
            .expect("queued write");
        assert_eq!(write.stream_id(), expected);
    }
}

#[test]
fn critical_bypasses_block() {
    let mut options = Config::from(Pair::try_config().expect("QUIC configuration"));
    options.streams.max_send_resident = 4;
    let options = Options::try_from(options).expect("resident budget");
    let Pair {
        client: mut quic, ..
    } = Pair::try_with(Pair::try_config().expect("server configuration"), options)
        .expect("QUIC bridge fixture");
    quic.access(|mut scope| {
        let id = scope.sender().open_bidi().expect("pressure stream").send();
        assert!(matches!(
            scope.sender().try_send(id, send::Buffer::Owned(vec![0; 4])),
            SendOutcome::Accepted,
        ));
        let mut h3 = Session::<_, block::Response>::new().expect("H3 session");
        let target = h3.egress().open_scope(&mut scope).expect("request stream");
        h3.send()
            .bind(target)
            .expect("request owner")
            .owned(b"body".to_vec(), Boundary::More)
            .expect("staged body");
        assert!(h3.egress().flush_scope(&mut scope).expect("blocked flush") == Flush::Blocked);
        assert_eq!(h3.h3().wire_len(), 6);
        assert_eq!(h3.h3().resident_len(), 4);

        let control = h3
            .egress()
            .start_scope(&mut scope)
            .expect("critical stream bypasses pressure");
        assert_eq!(control.get(), 2);
        assert_eq!(h3.h3().wire_len(), 6);
        assert_eq!(h3.h3().resident_len(), 4);
        assert_eq!(scope.view().send().charge().segments, 2);
        assert_eq!(scope.view().send().resident(), 4);
    });
}

#[test]
fn blocked_keeps_owner() {
    let mut options = Config::from(Pair::try_config().expect("QUIC configuration"));
    options.streams.max_send_resident = 4;
    let options = Options::try_from(options).expect("resident budget");
    let Pair {
        client: mut quic, ..
    } = Pair::try_with(Pair::try_config().expect("server configuration"), options)
        .expect("QUIC bridge fixture");
    quic.access(|mut scope| {
        let pressure = scope.sender().open_bidi().expect("pressure stream").send();
        assert!(matches!(
            scope
                .sender()
                .try_send(pressure, send::Buffer::Owned(vec![0; 4])),
            SendOutcome::Accepted,
        ));
        let mut h3 = Session::<_, block::Response>::with_config(options::Config {
            egress: options::Egress {
                write_capacity: 3,
                wire_bytes: 7,
                resident_bytes: usize::MAX,
            },
            ..options::Config::default()
        })
        .expect("H3 staging budget");
        let target = h3.egress().open_scope(&mut scope).expect("request stream");
        let id = target.stream_id();
        h3.send()
            .bind(target)
            .expect("request owner")
            .owned(b"body".to_vec(), Boundary::More)
            .expect("staged body");

        assert!(h3.egress().flush_scope(&mut scope).expect("blocked flush") == Flush::Blocked);
        assert_eq!(h3.h3().wire_len(), 6);
        assert_eq!(h3.h3().resident_len(), 4);
        assert_eq!(
            h3.h3().retained(id).expect("retained charge"),
            hold::Charge::from_owner(4, 4)
        );
        let other = Id::new(8).expect("other stream id");
        assert!(h3.h3().retained(other).expect("retained charge").is_empty());
        assert_eq!(
            h3.send().owned(other, b"x".to_vec(), Boundary::More),
            Err(Error::BudgetWire {
                retained: 6,
                additional: 3,
                limit: 7
            }),
            "a popped but unaccepted owner must remain charged"
        );
        scope
            .sender()
            .reset(pressure, Code::ZERO, &mut ())
            .expect("release pressure");
        assert!(h3.egress().flush_scope(&mut scope).expect("admitted flush") == Flush::Drained);
        assert_eq!(h3.h3().wire_len(), 0);
        assert_eq!(h3.h3().resident_len(), 0);
        assert!(h3.h3().retained(id).expect("retained charge").is_empty());
        h3.send()
            .owned(other, b"x".to_vec(), Boundary::More)
            .expect("acceptance releases staging charge");
    });
}
