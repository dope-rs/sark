use dope_quic::wire::stream::Id;
use sark_core::http::field::metadata::block;
use sark_core::manifold::stream::Boundary;
use sark_h3::{
    conn::{
        Connection, Error,
        event::Event,
        io::{Receive, Send, Step},
        options,
    },
    frame::{ParseError, Settings},
};

#[test]
fn settings_identifiers() {
    let control = Id::new(2).expect("peer control");
    for setting in [0, 2, 3, 4, 5] {
        let mut conn = Connection::<_, _, block::Plan>::new().expect("connection");
        assert_eq!(
            Receive::new(&mut conn).append(control, &[0, 4, 2, setting, 0], Boundary::More),
            Err(Error::Parse(ParseError::BadSettings))
        );
    }
    let mut conn = Connection::<_, _, block::Plan>::new().expect("connection");
    Receive::new(&mut conn)
        .append(control, &[0, 4, 2, 0x21, 0], Boundary::More)
        .expect("unknown setting ignored");
    assert!(matches!(conn.events().poll_token(),
        Ok(Step::Item(Event::Settings(settings))) if settings == Settings::default()));
}

#[test]
fn received_goaway_order() {
    fn check<H: block::Initial>(control: u64, first: u8, next: u8, invalid: u8) {
        let mut conn = Connection::<_, _, H>::new().expect("connection");
        let control = Id::new(control).expect("peer control");
        Receive::new(&mut conn)
            .append(control, &[0, 4, 0], Boundary::More)
            .expect("settings");
        assert!(matches!(
            conn.events().poll_token(),
            Ok(Step::Item(Event::Settings(_)))
        ));
        for id in [first, next, next] {
            Receive::new(&mut conn)
                .append(control, &[7, 1, id], Boundary::More)
                .expect("nonincreasing GOAWAY");
            assert!(matches!(conn.events().poll_token(),
                Ok(Step::Item(Event::GoAway { id: actual })) if actual == u64::from(id)));
        }
        assert_eq!(
            Receive::new(&mut conn).append(control, &[7, 1, invalid], Boundary::More),
            Err(Error::GoAwayOrder {
                previous: u64::from(next),
                actual: u64::from(invalid),
            })
        );
    }
    check::<block::Response>(3, 8, 4, 8);
    check::<block::Plan>(2, 9, 5, 6);
    let mut conn = Connection::<_, _, block::Response>::new().expect("connection");
    let control = Id::new(3).expect("peer control");
    Receive::new(&mut conn)
        .append(control, &[0, 4, 0], Boundary::More)
        .expect("settings");
    assert_eq!(
        Receive::new(&mut conn).append(control, &[7, 1, 3], Boundary::More),
        Err(Error::GoAwayId(3))
    );
}

#[test]
fn sent_goaway_order() {
    fn check<H: block::Initial>(control: u64, first: u64, next: u64, invalid: u64) {
        let mut conn = Connection::<_, _, H>::new().expect("connection");
        conn.control()
            .open(Id::new(control).expect("local control"))
            .expect("control");
        if H::REQUEST {
            assert_eq!(Send::new(&mut conn).goaway(3), Err(Error::GoAwayId(3)));
        }
        for id in [first, next, next] {
            Send::new(&mut conn)
                .goaway(id)
                .expect("nonincreasing GOAWAY");
        }
        let queued = conn.wire_len();
        assert_eq!(
            Send::new(&mut conn).goaway(invalid),
            Err(Error::GoAwayOrder {
                previous: next,
                actual: invalid,
            })
        );
        assert_eq!(conn.wire_len(), queued);
    }
    check::<block::Response>(2, 9, 5, 6);
    check::<block::Plan>(3, 8, 4, 8);
}

#[test]
fn critical_direction() {
    let mut conn = Connection::<_, _, block::Plan>::new().expect("connection");
    let mut control = conn.control();
    let wrong = Err(Error::StreamKind { stream_id: 0 });
    assert_eq!(control.open_encoder(Id::ZERO), wrong);
    control.open(Id::new(3).expect("control")).expect("control");
    control
        .open_encoder(Id::new(7).expect("encoder"))
        .expect("encoder");
    control
        .open_decoder(Id::new(11).expect("decoder"))
        .expect("decoder");
    assert_eq!(control.open(Id::ZERO), wrong);
    assert_eq!(control.open_decoder(Id::ZERO), wrong);
    assert_eq!(
        control.open_encoder(Id::ZERO),
        Err(Error::EncoderExists {
            existing: 7,
            attempted: 0,
        })
    );
}

#[test]
fn goaway_rollback() {
    let mut config = options::Config::default();
    config.egress.write_capacity = 2;
    let mut conn = Connection::<_, _, block::Plan>::with_config(config).expect("connection");
    conn.control()
        .open(Id::new(3).expect("local control"))
        .expect("control");
    conn.control()
        .open_encoder(Id::new(7).expect("local encoder"))
        .expect("critical queue full");
    for (rejected, accepted) in [(4, 8), (0, 4)] {
        assert!(matches!(
            Send::new(&mut conn).goaway(rejected),
            Err(Error::Egress(_))
        ));
        conn.events()
            .poll_write()
            .expect("queued write")
            .expect("queue was full");
        Send::new(&mut conn)
            .goaway(accepted)
            .expect("rejected GOAWAY did not lower the committed ID");
    }
}
