use core::num::NonZero;

use sark_http::literal;

use crate::common::{field::entry, ledger::Encoder as _};
use dope_test::alloc::Tracker;
use sark_h3::qpack::{
    encoder::Encoder,
    stream::{self, Instruction},
};

#[test]
fn releases_at_frontier() {
    let a = literal!(entry(b"x-a", b"a"));
    let b = literal!(entry(b"x-b", b"b"));
    let c = literal!(entry(b"x-c", b"c"));
    let step = Instruction::InsertCountIncrement {
        increment: NonZero::<u64>::MIN,
    };
    for (limit, second) in [(8, 4), (1, 0)] {
        let mut encoder = Encoder::try_dynamic(1024, 16, limit).expect("encoder");
        assert!(!encoder.take_wire().is_empty());
        for (seed, id, field) in [(60, 0, a), (64, second, b)] {
            assert!(!encoder.try_field(seed, field).expect("insert"));
            if second != 0 {
                assert!(!encoder.take_wire().is_empty());
            }
            assert!(encoder.try_field(id, field).expect("dynamic"));
        }
        let (field, start) = if second == 0 {
            (b, 4)
        } else {
            assert!(!encoder.try_field(68, c).expect("insert"));
            assert!(!encoder.take_wire().is_empty());
            encoder.set_blocked(1);
            (c, 8)
        };
        assert!(!encoder.try_field(start, field).expect("full"));
        encoder.try_feedback(step).expect("first threshold");
        assert!(!encoder.try_field(start + 4, field).expect("still full"));
        encoder.try_feedback(step).expect("last threshold");
        if second == 0 {
            assert!(!encoder.try_field(68, c).expect("insert"));
        }
        assert!(encoder.try_field(start + 8, c).expect("released"));
    }
}

#[test]
fn slots_survive_reuse() {
    const STREAMS: u64 = 64;

    let field = literal!(entry(b"x-stable", b"slot"));
    let mut harness = Encoder::try_dynamic(1024, STREAMS as usize, STREAMS).expect("QPACK encoder");
    assert!(!harness.take_wire().is_empty());
    assert!(!harness.try_field(400, field).expect("test section encodes"));
    assert!(!harness.take_wire().is_empty());

    for index in 0..STREAMS {
        assert!(harness.try_field(index * 4, field).expect("dynamic"));
    }
    let mut wire = Vec::new();
    for index in (0..STREAMS).step_by(2) {
        Instruction::StreamCancellation {
            stream_id: index * 4,
        }
        .try_encode(&mut wire)
        .expect("cancel");
    }
    Instruction::InsertCountIncrement {
        increment: NonZero::<u64>::MIN,
    }
    .try_encode(&mut wire)
    .expect("increment");
    for index in (1..STREAMS).step_by(2) {
        Instruction::SectionAcknowledgment {
            stream_id: index * 4,
        }
        .try_encode(&mut wire)
        .expect("ack");
    }
    assert_eq!(harness.ingest(&wire), Ok(wire.len()));

    for index in 0..STREAMS {
        assert!(
            harness
                .try_field(800 + index * 4, field)
                .expect("test section encodes")
        );
    }
    assert!(
        !harness
            .try_field(1200, field)
            .expect("test section encodes"),
        "the section slab must expose its exact fixed capacity"
    );

    assert_eq!(
        harness.try_feedback(Instruction::SectionAcknowledgment { stream_id: 0 }),
        Err(stream::Error::UnknownSection { stream_id: 0 })
    );
    harness
        .try_feedback(Instruction::StreamCancellation { stream_id: 800 })
        .expect("QPACK feedback");
    assert!(
        harness
            .try_field(1204, field)
            .expect("test section encodes"),
        "a rejected instruction must not erase the section ledger"
    );
}

#[test]
fn repairs_floor_on_reuse() {
    let a = literal!(entry(b"x-a", b"a"));
    let b = literal!(entry(b"x-b", b"b"));
    let c = literal!(entry(b"x-c", b"c"));
    let d = literal!(entry(b"x-d", b"d"));
    let mut encoder = Encoder::try_dynamic(108, 3, 3).expect("QPACK encoder");
    encoder
        .encode_for(60, [a, b, c])
        .expect("three 36-byte inserts");
    assert!(!encoder.take_wire().is_empty());
    for (stream, field) in [(4, b), (0, a), (8, c)] {
        assert!(encoder.try_field(stream, field).expect("dynamic reference"));
    }
    encoder
        .try_feedback(Instruction::SectionAcknowledgment { stream_id: 0 })
        .expect("remove the oldest reference");
    assert!(
        !encoder
            .try_field(12, d)
            .expect("replace the released entry")
    );
    assert_eq!(&encoder.take_wire()[..], b"\x43x-d\x01d");
    assert!(encoder.try_field(12, d).expect("reuse the freed section"));
    encoder
        .try_feedback(Instruction::StreamCancellation { stream_id: 8 })
        .expect("cancel the moved section");
    encoder
        .try_feedback(Instruction::InsertCountIncrement {
            increment: NonZero::new(3).expect("remaining inserts"),
        })
        .expect("all insertions received");
    encoder
        .encode_for(16, [a])
        .expect("oldest entry still protected");
    assert!(encoder.take_wire().is_empty());
    encoder
        .try_feedback(Instruction::StreamCancellation { stream_id: 4 })
        .expect("release the new minimum");
    encoder.encode_for(20, [a]).expect("oldest entry released");
    assert_eq!(&encoder.take_wire()[..], b"\x43x-a\x01a");
}

#[test]
fn ledger_churn_is_stable() {
    let trace = Tracker::begin();
    let mut encoder = Encoder::try_bounded(256, 1024).expect("ledger");
    assert_eq!(trace.finish().allocations, 2);
    assert!(!encoder.take_wire().is_empty());

    let field = literal!(entry(b"x-churn", b"stable"));
    let mut harness = Encoder::try_dynamic(256, 1, 1).expect("encoder");
    assert!(!harness.take_wire().is_empty());
    let mut output = Vec::with_capacity(64);
    harness.encode(4, [field], &mut output).expect("prime");
    assert!(!harness.take_wire().is_empty());
    output.clear();

    let feedback = [
        Instruction::SectionAcknowledgment { stream_id: 4 },
        Instruction::StreamCancellation { stream_id: 4 },
    ]
    .map(|step| {
        let mut wire = Vec::with_capacity(step.encoded_len());
        step.try_encode(&mut wire).expect("feedback");
        wire
    });
    let trace = Tracker::begin();
    for input in feedback.iter().cycle().take(1024) {
        harness.encode(4, [field], &mut output).expect("reuse");
        assert_eq!(harness.ingest(input), Ok(input.len()));
        output.clear();
    }
    assert_eq!(trace.finish().allocations, 0);
}

#[test]
fn keeps_flat_stream_ids() {
    let field = literal!(entry(b"x-shared", b"value"));
    let mut harness = Encoder::try_dynamic(1024, 4, 2).expect("QPACK encoder");
    assert!(!harness.take_wire().is_empty());
    let mut output = Vec::new();
    let cancel = Instruction::StreamCancellation { stream_id: 4 };
    let ack = Instruction::SectionAcknowledgment { stream_id: 8 };
    for (feedback, streams, dynamic) in [
        (&[][..], &[400][..], false),
        (&[], &[4, 8, 4, 8], true),
        (&[cancel, ack, ack], &[12, 16, 12, 16], true),
        (&[], &[20], false),
    ] {
        for &step in feedback {
            harness.try_feedback(step).expect("QPACK feedback");
        }
        for &stream in streams {
            output.clear();
            harness
                .encode(stream, [field], &mut output)
                .expect("field section");
            let prefix = output.first().expect("field section prefix");
            assert_eq!(*prefix != 0, dynamic, "stream {stream}");
        }
    }
}

#[test]
fn cancels_after_rebucket() {
    let fields = [
        literal!(entry(b"x-first", b"one")),
        literal!(entry(b"x-second", b"two")),
        literal!(entry(b"x-third", b"three")),
    ];
    let mut harness = Encoder::try_dynamic(1024, 4, 2).expect("QPACK encoder");
    assert!(!harness.take_wire().is_empty());
    for field in fields {
        harness.encode_for(60, [field]).expect("seed insertion");
    }
    for stream in [0, 4] {
        assert!(
            harness
                .try_field(stream, fields[2])
                .expect("blocked section")
        );
    }
    harness
        .try_feedback(Instruction::InsertCountIncrement {
            increment: NonZero::<u64>::MIN.saturating_add(1),
        })
        .expect("QPACK feedback");
    for stream in [4, 0] {
        harness
            .try_feedback(Instruction::StreamCancellation { stream_id: stream })
            .expect("QPACK feedback");
    }
    harness.set_blocked(1);
    assert!(
        harness
            .try_field(8, fields[2])
            .expect("released blocked capacity")
    );
}
