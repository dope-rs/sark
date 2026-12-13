use crate::common::{
    atomic::Setup,
    conn::{bridge::Pair, build::Fields as _, next_event},
    field::entry,
    message::promise::Authority,
};
use sark_http::{field::metadata::block, literal};

pub mod common;

use dope_quic::conn::life::options::{Config, Options};

use dope_quic::{conn::stream::SendOutcome, errors::Code, stream::send, wire::stream::Id};
use o3::buffer::hold;
use sark_core::{manifold::stream::Boundary, route::fault::Full};
use sark_h3::{
    conn::{
        Connection, Error,
        event::Event,
        io::{Receive, Send},
        options,
    },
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
        Err(Error::QueueRegular(Full {
            used: 15,
            added: 1,
            limit: 15,
        })),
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
fn reply_after_reuse() {
    let mut config = options::Config::default();
    config.streams.capacity = 1;
    let mut conn = Connection::<_, _, block::Plan>::with_config(config).expect("server");
    let id = Id::ZERO;
    Receive::new(&mut conn)
        .append(id, Authority.try_headers().expect("request"), Boundary::End)
        .expect("complete request");
    assert!(matches!(
        next_event(&mut conn).expect("request HEADERS"),
        Some(Event::Headers { message, .. }) if message.boundary() == Boundary::End
    ));
    let head = Send::new(&mut conn)
        .headers(id, [literal!(entry(b":status", b"200"))], Boundary::More)
        .expect("response HEADERS");
    let next = Id::new(4096).expect("same ordinal slot");
    Receive::new(&mut conn)
        .append(next, &[], Boundary::More)
        .expect("ingress capacity reused before reply drains");
    Send::new(&mut conn)
        .owned(id, b"body".to_vec(), Boundary::End)
        .expect("later DATA");
    let charge = head
        .try_add(hold::Charge::from_owner(4, 4))
        .expect("charge");
    assert_eq!(conn.retained(id), Ok(charge));
    assert!(conn.retained(next).expect("independent owner").is_empty());
    let control = Id::new(3).expect("control stream");
    conn.control().open(control).expect("critical lane");
    assert_eq!(
        Receive::new(&mut conn).stop(id, None, Code::ZERO),
        Ok(charge)
    );
    assert!(conn.retained(id).expect("released reply").is_empty());
    let write = conn
        .events()
        .poll_write()
        .expect("output")
        .expect("control");
    assert_eq!(write.stream_id(), control);
    assert!(
        conn.events()
            .poll_write()
            .expect("discarded reply")
            .is_none()
    );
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
            Err(Error::BudgetWire(Full {
                used: 6,
                added: 3,
                limit: 7
            })),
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
