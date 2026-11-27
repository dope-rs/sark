use crate::common::{
    atomic::Setup,
    conn::bridge::{Pair, certificate},
};

pub mod common;

use dope_quic::{conn::stream::SendOutcome, errors::Code, stream::send, wire::stream::Id};
use o3::buffer::hold;
use sark_core::manifold::stream::Boundary;
use sark_h3::{
    conn::{Error, event::Role, io::Send, options},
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
            .owned(Id::new(0).expect("stream id"), vec![0x41], Boundary::More)
            .expect("regular write fits reserved queue");
    }
    assert!(
        (Send::new(&mut conn).owned(Id::new(0).expect("stream id"), vec![0x42], Boundary::More))
            == (Err(Error::QueueRegular {
                queued: 15,
                additional: 1,
                limit: 15,
            })),
        "regular output must not consume the critical slot"
    );

    conn.control()
        .open(Id::new(3).expect("stream id"))
        .expect("critical lane remains admissible");
    assert!(
        (conn
            .events()
            .poll_write()
            .expect("write queue")
            .expect("queued write")
            .stream_id())
            == (Id::new(3).expect("stream id"))
    );
    assert!(
        (conn
            .events()
            .poll_write()
            .expect("write queue")
            .expect("queued write")
            .stream_id())
            == (Id::new(0).expect("stream id"))
    );
}

#[test]
fn critical_bypasses_block() {
    let options = Pair::try_config()
        .expect("QUIC configuration")
        .into_builder()
        .resident(4)
        .try_build()
        .expect("resident budget");
    let Pair {
        client: mut quic, ..
    } = Pair::try_with(
        Pair::try_config().expect("server configuration"),
        options,
        certificate,
    )
    .expect("QUIC bridge fixture");
    quic.with_scope(|mut scope| {
        let mut streams = scope.streams();
        let id = streams.send().open_bidi().expect("pressure stream").send();
        assert!(matches!(
            streams.send().try_send(id, send::Buffer::Owned(vec![0; 4])),
            SendOutcome::Accepted,
        ));
    });
    let mut h3 = Session::with_role(Role::Client).expect("H3 session");
    let target = h3.egress().open(&mut quic).expect("request stream");
    h3.send()
        .bind(target)
        .expect("request owner")
        .owned(b"body".to_vec(), Boundary::More)
        .expect("staged body");
    assert!(h3.egress().flush(&mut quic).expect("blocked flush") == Flush::Blocked);
    assert_eq!(h3.h3().wire_len(), 6);
    assert_eq!(h3.h3().resident_len(), 4);

    let control = h3
        .egress()
        .start(&mut quic)
        .expect("critical stream bypasses pressure");
    assert_eq!(control.get(), 2);
    assert_eq!(h3.h3().wire_len(), 6);
    assert_eq!(h3.h3().resident_len(), 4);
    quic.with_scope(|mut scope| {
        let streams = scope.streams();
        assert_eq!(streams.view().usage().segments(), 2);
        assert_eq!(streams.view().usage().resident(), 4);
    });
}

#[test]
fn blocked_keeps_owner() {
    let options = Pair::try_config()
        .expect("QUIC configuration")
        .into_builder()
        .resident(4)
        .try_build()
        .expect("resident budget");
    let Pair {
        client: mut quic, ..
    } = Pair::try_with(
        Pair::try_config().expect("server configuration"),
        options,
        certificate,
    )
    .expect("QUIC bridge fixture");
    let pressure = quic.with_scope(|mut scope| {
        let mut streams = scope.streams();
        let id = streams.send().open_bidi().expect("pressure stream").send();
        assert!(matches!(
            streams.send().try_send(id, send::Buffer::Owned(vec![0; 4])),
            SendOutcome::Accepted,
        ));
        id.id()
    });
    let mut h3 = Session::with_config(
        Role::Client,
        options::Config {
            egress: options::Egress {
                write_capacity: 3,
                wire_bytes: 7,
                resident_bytes: usize::MAX,
            },
            ..options::Config::default()
        },
    )
    .expect("H3 staging budget");
    let target = h3.egress().open(&mut quic).expect("request stream");
    let id = target.stream_id();
    h3.send()
        .bind(target)
        .expect("request owner")
        .owned(b"body".to_vec(), Boundary::More)
        .expect("staged body");

    assert!(h3.egress().flush(&mut quic).expect("blocked flush") == Flush::Blocked);
    assert_eq!(h3.h3().wire_len(), 6);
    assert_eq!(h3.h3().resident_len(), 4);
    assert!(h3.h3().retained(id).expect("retained charge") == hold::Charge::from_owner(4, 4));
    assert!(
        h3.h3()
            .retained(Id::new(8).expect("stream id"))
            .expect("retained charge")
            .is_empty()
    );
    assert!(
        (h3.send().owned(
            Id::new(8).expect("stream id"),
            b"x".to_vec(),
            Boundary::More
        )) == (Err(Error::BudgetWire {
            retained: 6,
            additional: 3,
            limit: 7,
        })),
        "a popped but unaccepted owner must remain charged"
    );
    quic.with_scope(|mut scope| {
        let mut streams = scope.streams();
        let id = streams
            .view()
            .resolve_send(pressure)
            .expect("pressure owner");
        streams
            .send()
            .reset(id, Code::ZERO)
            .expect("release pressure");
    });
    assert!(h3.egress().flush(&mut quic).expect("admitted flush") == Flush::Drained);
    assert_eq!(h3.h3().wire_len(), 0);
    assert_eq!(h3.h3().resident_len(), 0);
    assert!(h3.h3().retained(id).expect("retained charge").is_empty());
    h3.send()
        .owned(
            Id::new(8).expect("stream id"),
            b"x".to_vec(),
            Boundary::More,
        )
        .expect("acceptance releases staging charge");
}
