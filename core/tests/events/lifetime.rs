use core::{array, mem};

use crate::common::life::{Events, NativeStream};
use o3::buffer::hold;
use sark_core::{
    body::credit,
    life::{
        self, audit, exchange,
        mode::{Disabled, Observed},
        sequence,
        sequence::observed::Session,
    },
};

#[test]
fn keeps_exchange_tag() {
    let mut mode = Observed::new(Events {
        events: 0,
        audits: 0,
    });
    let mut session = Session::default();
    let first = sequence::Mode::open(&mut mode, &mut session, 0_u8);
    credit::Mutation::Head.record(&mut life::Mode::body(&mut mode, first));
    let charge = hold::Charge::from_owner(41, 64);
    let tag = sequence::Mode::tag(&mode, first, charge);
    assert_eq!(
        mem::size_of_val(&tag),
        mem::size_of::<u64>() + mem::size_of::<hold::Charge>(),
    );

    let second = sequence::Mode::open(&mut mode, &mut session, 0_u8);
    credit::Mutation::Head.record(&mut life::Mode::body(&mut mode, second));
    life::Mode::<u8, u64>::audit(&mut mode, 0, audit::Snapshot::default);

    assert!(sequence::Mode::transport(&mode, 0, tag) == Some((first, charge)));
    assert!(sequence::Mode::current(&mode, &session, 0) == Some(second));
    assert_eq!(mode.observer().events, 4);
    assert_eq!(mode.observer().audits, 1);
}

#[test]
fn erases_disabled_tag() {
    type Tag = <Disabled as sequence::Mode<u8>>::TransportTag;
    type Session = <Disabled as sequence::Mode<u8>>::Session;

    assert_eq!(mem::size_of::<Disabled>(), mem::size_of::<Observed<()>>());
    assert_eq!(mem::align_of::<Disabled>(), mem::align_of::<Observed<()>>());

    let mode = Disabled(());
    let exchange = exchange::Id::new(7, 11);
    let tag = sequence::Mode::tag(&mode, exchange, hold::Charge::from_owner(41, 64));
    assert_eq!(mem::size_of::<Tag>(), 0);
    assert_eq!(mem::size_of::<Session>(), 0);
    assert!(sequence::Mode::transport(&mode, exchange.connection(), tag).is_none());
}

#[test]
fn keeps_stream_type() {
    let exchange = exchange::Id::new(7_u16, NativeStream(13));

    assert_eq!(exchange.connection(), 7);
    assert!(exchange.stream() == NativeStream(13));
    assert_eq!(
        mem::size_of_val(&exchange),
        mem::size_of::<(u16, NativeStream)>(),
    );
}

#[test]
fn audit_fails_closed() {
    let required = audit::Capability::REQUEST_BOOK_ENTRIES
        .union(audit::Capability::PRE_ADMISSION_BYTES)
        .union(audit::Capability::LIVE_TASKS)
        .union(audit::Capability::H3_RESPONSE_OWNER_BYTES);

    assert!(!audit::Snapshot::default().is_zero(required));
    for (bytes, empty) in [(0, true), (1, false)] {
        let snapshot = audit::Snapshot::default()
            .request(0, bytes, 0, 0)
            .live_tasks(0)
            .h3_bytes(0);
        assert_eq!(snapshot.is_zero(required), empty);
    }
}

#[test]
fn round_trips_audit() {
    let mut peak = [0; 16];
    peak[5] = 6;
    let snapshot = audit::Snapshot::from_parts(audit::Capability::REQUEST_OWNER_PEAK_BYTES, peak)
        .request(1, 2, 3, 4)
        .owner_bytes(5)
        .owners(7)
        .task(8, 9, 10)
        .streams(11, 12, 13)
        .h3_bytes(14)
        .wire_bytes(15)
        .stage_bytes(16);
    let values = array::from_fn(|i| i + 1);
    let caps = audit::Capability::ALL;
    assert_eq!(snapshot.as_parts(), (caps, &values));
    assert_eq!(audit::Snapshot::from_parts(caps, values), snapshot);
}
