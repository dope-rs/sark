use o3::buffer::{resident, segments::{self, Source, source}, storage};
use sark_grpc::message::{DataChunk, Deframer, Error};

#[test]
fn rejected_header() {
    for (flag, max, expected) in [
        (2, 1, Error::BadCompressionFlag(2)),
        (0, 0, Error::MessageTooLarge { len: 1, max: 0 }),
    ] {
        let pool = source::Pool::try_new(segments::Plan {
            segments: 1,
            chains: 0,
        })
        .expect("one input segment");
        let mut input = DataChunk::from(Source::from(resident::Shared::from(
            storage::Shared::try_copy(&[flag, 0, 0, 0, 1, b'x']).expect("wire bytes"),
        )));
        let mut deframer = Deframer::new(max);
        for _ in 0..2 {
            assert_eq!(
                deframer.next(&mut input, &pool).err(),
                Some(expected.clone())
            );
        }
        assert_eq!(input.len(), 1);
        assert!(!deframer.is_idle());
        let mut empty = DataChunk::from(Source::EMPTY);
        assert_eq!(deframer.next(&mut empty, &pool).err(), Some(expected));
    }
}

#[test]
fn retry_capacity() {
    let wire = storage::Shared::try_copy(&[0, 0, 0, 0, 1, b'x']).expect("wire bytes");
    let pointer = wire.as_slice().as_ptr().wrapping_add(5);
    let mut input = DataChunk::from(Source::from(resident::Shared::from(wire)));
    let full = source::Pool::try_new(segments::Plan {
        segments: 0,
        chains: 0,
    })
    .expect("empty output capacity");
    let mut deframer = Deframer::new(1);
    assert!(matches!(
        deframer.next(&mut input, &full),
        Err(Error::Transfer(segments::Error::SegmentCapacity(shortage)))
            if shortage.requested.get() == 1 && shortage.available == 0
    ));
    let ready = source::Pool::try_new(segments::Plan {
        segments: 1,
        chains: 0,
    })
    .expect("one output segment");
    let frame = deframer
        .next(&mut input, &ready)
        .expect("capacity retry")
        .expect("retained admitted header")
        .into_plain()
        .expect("uncompressed frame must become plain");
    let bytes = frame.payload.contiguous().expect("one retained segment");
    assert_eq!(bytes, b"x");
    assert_eq!(bytes.as_ptr(), pointer);
    assert!(deframer.is_idle());
    assert!(input.is_empty());
}

#[test]
fn retries_partial_body() {
    let outputs = source::Pool::try_new(segments::Plan {
        segments: 2,
        chains: 1,
    })
    .expect("two output segments and one descriptor");
    let mut held_input = Source::from(resident::Shared::from(
        storage::Shared::try_copy(b"held").expect("held bytes"),
    ));
    let mut held = Source::EMPTY;
    outputs.try_move(&mut held_input, &mut held, 4).expect("held output slot");
    let mut first = DataChunk::from(Source::from(resident::Shared::from(
        storage::Shared::try_copy(&[0, 0, 0, 0, 2, b'a']).expect("partial wire bytes"),
    )));
    let mut deframer = Deframer::new(2);
    assert!(
        deframer
            .next(&mut first, &outputs)
            .expect("partial body")
            .is_none()
    );
    let mut input = DataChunk::from(Source::from(resident::Shared::from(
        storage::Shared::try_copy(b"b").expect("remaining wire byte"),
    )));
    assert!(matches!(
        deframer.next(&mut input, &outputs),
        Err(Error::Transfer(segments::Error::SegmentCapacity(shortage)))
            if shortage.requested.get() == 1 && shortage.available == 0
    ));
    assert_eq!(input.len(), 1);
    drop(held);
    let frame = deframer
        .next(&mut input, &outputs)
        .expect("partial body retry")
        .expect("complete retained body");
    assert_eq!(
        frame
            .payload
            .segments()
            .flat_map(|part| part.iter().copied())
            .collect::<Vec<_>>(),
        b"ab"
    );
    assert!(input.is_empty());
    assert!(deframer.is_idle());
}
