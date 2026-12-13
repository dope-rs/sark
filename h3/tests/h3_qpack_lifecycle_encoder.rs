use core::num::NonZero;
use sark_http::field::{Lower, metadata::block};

use sark_h3::conn::Error;
use sark_http::literal;

use crate::common::{
    conn::{build::Fields as _, next_event},
    field::entry,
    ledger::{Encoder as _, Section as _},
    message::promise::Authority,
    qpack,
};
pub mod common;

use dope_quic::wire::stream::Id;
use o3::depot::map::ledger;
use sark_core::manifold::stream::Boundary;
use sark_h3::{
    conn::{
        Connection,
        event::Event,
        io::Receive,
        options::{Config, Decode, Qpack},
    },
    frame::{STREAM_TYPE_QPACK_DECODER, STREAM_TYPE_QPACK_ENCODER},
    qpack::{decoder, encoder::Encoder, stream::Instruction},
};

#[test]
fn blocked_stream_fifo() {
    let a = literal!(entry(b"x-a", b"a"));
    let b = literal!(entry(b"x-b", b"b"));
    let mut encoder = Encoder::try_dynamic(256, 8, 1).expect("QPACK encoder");
    assert!(!encoder.take_wire().is_empty());

    assert!(
        !encoder
            .try_field(0, a)
            .expect("fixed QPACK test contract must hold")
    );
    assert!(!encoder.take_wire().is_empty());
    assert!(
        encoder
            .try_field(0, a)
            .expect("fixed QPACK test contract must hold")
    );

    assert!(
        !encoder
            .try_field(4, b)
            .expect("fixed QPACK test contract must hold")
    );
    assert!(!encoder.take_wire().is_empty());
    assert!(
        !encoder
            .try_field(4, b)
            .expect("fixed QPACK test contract must hold")
    );

    assert!(
        encoder
            .try_field(0, b)
            .expect("fixed QPACK test contract must hold")
    );
    encoder
        .try_feedback(Instruction::SectionAcknowledgment { stream_id: 0 })
        .expect("QPACK feedback");
    assert!(
        !encoder
            .try_field(4, b)
            .expect("fixed QPACK test contract must hold")
    );

    encoder
        .try_feedback(Instruction::SectionAcknowledgment { stream_id: 0 })
        .expect("QPACK feedback");
    assert!(
        encoder
            .try_field(4, b)
            .expect("fixed QPACK test contract must hold")
    );
}

#[test]
fn ack_advances_fifo() {
    let a = literal!(entry(b"x-a", b"a"));
    let b = literal!(entry(b"x-b", b"b"));
    let mut encoder = Encoder::try_dynamic(256, 8, 2).expect("QPACK encoder");
    assert!(!encoder.take_wire().is_empty());

    encoder
        .encode_for(8, [a])
        .expect("fixed QPACK test contract must hold");
    assert!(!encoder.take_wire().is_empty());
    assert!(
        encoder
            .try_field(0, a)
            .expect("fixed QPACK test contract must hold")
    );
    encoder
        .encode_for(8, [b])
        .expect("fixed QPACK test contract must hold");
    assert!(!encoder.take_wire().is_empty());
    assert!(
        encoder
            .try_field(0, b)
            .expect("fixed QPACK test contract must hold")
    );

    encoder.set_blocked(0);
    encoder
        .try_feedback(Instruction::SectionAcknowledgment { stream_id: 0 })
        .expect("QPACK feedback");
    assert!(
        !encoder
            .try_field(4, b)
            .expect("fixed QPACK test contract must hold"),
        "the first ACK must prove only the first section's insert count"
    );

    encoder
        .try_feedback(Instruction::SectionAcknowledgment { stream_id: 0 })
        .expect("QPACK feedback");
    assert!(
        encoder
            .try_field(12, b)
            .expect("fixed QPACK test contract must hold"),
        "the second FIFO ACK releases the newer required insert count"
    );
}

#[test]
fn cancel_reuses_slot() {
    let field = literal!(entry(b"x-slot", b"one"));
    let mut encoder = Encoder::try_dynamic(256, 1, 8).expect("QPACK encoder");
    assert!(!encoder.take_wire().is_empty());

    encoder
        .encode_for(0, [field])
        .expect("fixed QPACK test contract must hold");
    assert!(!encoder.take_wire().is_empty());
    assert!(
        encoder
            .try_field(0, field)
            .expect("fixed QPACK test contract must hold")
    );
    assert!(
        !encoder
            .try_field(4, field)
            .expect("fixed QPACK test contract must hold"),
        "ledger exhaustion must degrade compression, not response liveness"
    );

    encoder
        .try_feedback(Instruction::StreamCancellation { stream_id: 0 })
        .expect("QPACK feedback");
    assert!(
        encoder
            .try_field(4, field)
            .expect("fixed QPACK test contract must hold")
    );

    let mut stale = Vec::new();
    assert!(
        Instruction::StreamCancellation { stream_id: 0 }
            .try_encode(&mut stale)
            .is_ok()
    );
    assert_eq!(
        encoder.ingest(&stale),
        Ok(stale.len()),
        "a stale stream id cannot release a recycled generational slot"
    );
}

#[test]
fn cancels_after_fin() {
    let mut conn = Connection::<_, _, block::Plan>::new().expect("connection");
    let request = Authority.try_headers().expect("request HEADERS");
    Receive::new(&mut conn)
        .append(Id::ZERO, &request, Boundary::End)
        .expect("completed request");
    while next_event(&mut conn).expect("request").is_some() {}

    let mut feedback = vec![STREAM_TYPE_QPACK_DECODER.get() as u8];
    assert!(
        Instruction::StreamCancellation { stream_id: 0 }
            .try_encode(&mut feedback)
            .is_ok()
    );
    Receive::new(&mut conn)
        .append(
            Id::new(2).expect("decoder stream"),
            &feedback,
            Boundary::More,
        )
        .expect("cancellation after request FIN");
    assert!(matches!(
        next_event(&mut conn).expect("typed cancellation"),
        Some(Event::QpackCancelled { cancel }) if cancel.stream() == Id::ZERO
    ));
}

/// A zero required insert count cannot expose an existing post-base entry.
#[test]
fn zero_rejects_dynamic() {
    let mut decoder = decoder::Decoder::try_dynamic(256, 128).expect("test decoder counts");
    let mut input = Vec::new();
    qpack::Instruction::Capacity(128)
        .try_encode(&mut input)
        .expect("QPACK fixture");
    decoder
        .ingest(&input)
        .expect("fixed QPACK test contract must hold");
    input.clear();
    qpack::Instruction::Insert {
        name: b"x-present",
        value: b"must-not-be-visible",
    }
    .try_encode(&mut input)
    .expect("QPACK fixture");
    decoder
        .ingest(&input)
        .expect("fixed QPACK test contract must hold");
    assert_eq!(decoder.insert_count(), 1);

    assert_eq!(
        decoder.decode(&[0x00, 0x00, 0x10]).err(),
        Some(decoder::Error::DynamicDisabled {
            byte: 0x10,
            index: 0,
        }),
        "dynamic reference requires a nonzero insertion count"
    );
}

#[test]
fn reject_rolls_back() {
    let mut decoder = decoder::Decoder::try_dynamic(1024, 64).expect("test decoder counts");
    let mut input = Vec::new();
    qpack::Instruction::Insert {
        name: b"x-invalid",
        value: b"before-capacity",
    }
    .try_encode(&mut input)
    .expect("QPACK fixture");

    assert_eq!(
        decoder.ingest(&input),
        Err(decoder::ingress::error::Error::TableCapacity(
            ledger::Capacity {
                required: 32,
                limit: 0,
            }
        ))
    );
    assert_eq!(decoder.insert_count(), 0);
}

#[test]
fn error_preserves_budget() {
    let mut receiver = Connection::<_, _, block::Plan>::with_config(Config {
        qpack: Qpack {
            decoder: Decode {
                table_bytes: 128,
                ..Decode::default()
            },
            ..Qpack::default()
        },
        ..Config::default()
    })
    .expect("fixed QPACK test contract must hold");
    let mut input = STREAM_TYPE_QPACK_ENCODER.pack().as_ref().to_vec();
    qpack::Instruction::Capacity(128)
        .try_encode(&mut input)
        .expect("QPACK fixture");
    qpack::Instruction::Insert {
        name: b"x-before-error",
        value: b"retained",
    }
    .try_encode(&mut input)
    .expect("QPACK fixture");
    input.push(0x01);

    assert!(
        Receive::new(&mut receiver).append(Id::new(2).expect("stream id"), input, Boundary::More)
            == Err(Error::QpackEncoderStream(
                decoder::ingress::error::Error::DynamicReference {
                    relative: 1,
                    resident: 1,
                }
            ))
    );
    assert_eq!(receiver.wire_len(), 1);
    receiver
        .control()
        .open_decoder(Id::new(3).expect("stream id"))
        .expect("fixed QPACK test contract must hold");
    assert!(
        receiver
            .events()
            .poll_write()
            .expect("fixed QPACK test contract must hold")
            .expect("decoder stream feedback owner")
            .stream_id()
            == Id::new(3).expect("stream id")
    );
    assert_eq!(receiver.wire_len(), 0);
}

#[test]
fn refs_block_eviction() {
    let a = literal!(entry(b"x-a", b"a"));
    let b = literal!(entry(b"x-b", b"b"));
    let mut encoder = Encoder::try_dynamic(64, 4, 2).expect("QPACK encoder");
    assert!(!encoder.take_wire().is_empty());

    encoder
        .encode_for(8, [a])
        .expect("fixed QPACK test contract must hold");
    assert!(!encoder.take_wire().is_empty());

    encoder
        .encode_for(16, [b])
        .expect("unreferenced field remains encodable");
    assert!(
        encoder.take_wire().is_empty(),
        "an unacknowledged insertion cannot be evicted before any field references it"
    );

    assert!(
        encoder
            .encode_for(0, [a, b])
            .expect("fixed QPACK test contract must hold")
            .is_dynamic()
    );
    assert!(
        encoder.take_wire().is_empty(),
        "a later field cannot evict an entry referenced by its own section"
    );
    encoder
        .encode_for(4, [b])
        .expect("fixed QPACK test contract must hold");
    assert!(
        encoder.take_wire().is_empty(),
        "another section cannot evict an outstanding reference"
    );

    encoder
        .try_feedback(Instruction::StreamCancellation { stream_id: 0 })
        .expect("QPACK feedback");
    encoder
        .encode_for(12, [b])
        .expect("fixed QPACK test contract must hold");
    assert!(
        encoder.take_wire().is_empty(),
        "cancellation releases references without acknowledging table receipt"
    );
    encoder
        .try_feedback(Instruction::InsertCountIncrement {
            increment: NonZero::<u64>::MIN,
        })
        .expect("insertion receipt");
    assert!(
        encoder
            .encode_for(20, [a, b])
            .expect("received entry stays referenced within the section")
            .is_dynamic()
    );
    assert!(
        encoder.take_wire().is_empty(),
        "same-section references protect received entries"
    );
    encoder
        .encode_for(24, [b])
        .expect("another section remains encodable");
    assert!(
        encoder.take_wire().is_empty(),
        "outstanding references protect received entries"
    );
    encoder
        .try_feedback(Instruction::StreamCancellation { stream_id: 20 })
        .expect("received section cancellation");
    encoder
        .encode_for(28, [b])
        .expect("received unreferenced entry can be evicted");
    assert!(!encoder.take_wire().is_empty());
}

#[test]
fn staged_and_base() {
    let mut encoder = Encoder::try_dynamic(128, 2, 1).expect("QPACK encoder");
    let base = literal!(entry(b"x", b"a"));
    let staged = literal!(entry(b"y", b"b"));
    let named = literal!(entry(b"x", b"c"));
    encoder.encode_for(0, [base]).expect("initial insertion");
    let section = encoder
        .encode_for(4, [staged, staged, base, named])
        .expect("mixed references");
    assert_eq!(section.lines(), b"\x21y\x01b\x10\x80\x40\x01c");
}

#[test]
fn dynamic_name_wire() {
    let mut encoder = Encoder::try_dynamic(64, 2, 1).expect("QPACK encoder");
    let seed = literal!(entry(b"x", b"a"));
    let field = literal!(entry(b"x", b"b"));
    let output = qpack::Generated(
        literal!(Lower::try_bytes(b"x")),
        field.value(),
        field.indexing(),
    );
    let post = encoder
        .encode_for(0, ([seed, field], &output))
        .expect("staged name");
    let pre = encoder
        .encode_for(0, ([field], output))
        .expect("committed name");
    assert_eq!(post.lines(), b"\x21x\x01a\x00\x01b\x00\x01b");
    assert_eq!(pre.lines(), b"\x40\x01b\x40\x01b");
}

#[test]
fn selected_ref_eviction() {
    let a = literal!(entry(b"x-a", b"a"));
    let b = literal!(entry(b"x-b", b"b"));
    let mut encoder = Encoder::try_dynamic(72, 4, 0).expect("QPACK encoder");
    assert!(!encoder.take_wire().is_empty());
    for stream in [0, 4] {
        assert!(!encoder.try_field(stream, a).expect("speculative insertion"));
    }
    assert!(!encoder.take_wire().is_empty());
    let received = Instruction::InsertCountIncrement {
        increment: NonZero::<u64>::MIN,
    };
    encoder.try_feedback(received).expect("first insertion");
    let older = encoder.encode_for(4, [a]).expect("received older match");
    assert_eq!(older.lines(), &[0x81]);
    encoder
        .try_feedback(Instruction::SectionAcknowledgment { stream_id: 4 })
        .expect("release older match");
    encoder.try_feedback(received).expect("second insertion");
    let newest = encoder.encode_for(8, [a]).expect("newest received match");
    assert_eq!(newest.lines(), &[0x80]);
    encoder
        .encode_for(12, [b])
        .expect("unreferenced older duplicate can be evicted");
    assert_eq!(&encoder.take_wire()[..], b"\x43x-b\x01b");
}
