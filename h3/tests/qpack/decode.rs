use dope_quic::wire::stream::Id;
use sark_core::http::field::metadata::block;
use sark_core::manifold::stream::Boundary;
use sark_h3::{
    conn::{
        Connection, Error,
        event::Event,
        io::{Receive, Step},
        options::{Config, Ingress},
    },
    qpack::{decoder, stream},
};

#[test]
fn fragmented_cancel() {
    let mut conn = Connection::<_, _, block::Plan>::with_config(Config {
        ingress: Ingress {
            event_capacity: 1,
            ..Ingress::default()
        },
        ..Config::default()
    })
    .expect("connection");
    let id = Id::new(2).expect("decoder stream");
    Receive::new(&mut conn)
        .append(id, vec![3, 0x7f], Boundary::More)
        .expect("incomplete cancellation");
    Receive::new(&mut conn)
        .append(id, vec![1, 0x40], Boundary::More)
        .expect("segmented cancellation fills the event queue before the next instruction");
    for expected in [64, 0] {
        assert!(matches!(
            conn.events().poll_token().expect("cancellation survives pressure"),
            Step::Item(Event::QpackCancelled { cancel }) if cancel.stream().get() == expected
        ));
    }
    assert_eq!(
        Receive::new(&mut conn).append(id, vec![0], Boundary::More),
        Err(Error::QpackDecoderStream(stream::Error::ZeroIncrement))
    );
}

#[test]
fn cancel_rejects_large_id() {
    let mut conn = Connection::<_, _, block::Plan>::new().expect("connection");
    let mut wire = vec![3];
    assert!(
        stream::Instruction::StreamCancellation { stream_id: 1 << 62 }
            .try_encode(&mut wire)
            .is_ok()
    );
    assert_eq!(
        Receive::new(&mut conn).append(Id::new(2).expect("decoder"), wire, Boundary::More),
        Err(Error::QpackDecoderStream(stream::Error::StreamId(
            dope_quic::wire::varint::Error::TooLarge { value: 1 << 62 }
        )))
    );
}

#[test]
fn lead_counts() {
    let mut fields = decoder::Decoder::try_dynamic(256, 0).expect("field decoder");
    assert!(matches!(
        fields.decode(&[0, 0, 0x27, 0x80]),
        Err(decoder::Error::Incomplete { available: 2 })
    ));
    assert!(matches!(
        fields.decode(&[0, 0, 0x27, 1, b'x']),
        Err(decoder::Error::LiteralLength {
            encoded: 8,
            available: 1
        })
    ));
    assert_eq!(
        fields.decode(&[0, 0, 0x40, 1]).err(),
        Some(decoder::Error::LiteralLength {
            encoded: 1,
            available: 0,
        })
    );
}
