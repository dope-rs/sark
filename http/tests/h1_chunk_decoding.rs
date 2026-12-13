pub mod common;

use common::wire::chunks;
use core::ptr;
use dope_test::alloc::Tracker;
use sark_http::h1::{
    chunk::{self, Axis, Fragment, Framer, Limit},
    codec::decode::chunks::{Decoder, Error, Event},
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn splits_preserve_framing() {
    for (wire, expected, maximum) in chunks::FRAMING {
        let limits = Limit::with_body(maximum);
        let mut body = Vec::with_capacity(expected.len());
        for split in 0..=wire.len() {
            let mut framer = Framer::default();
            let mut complete = 0usize;
            let mut ends = 0usize;
            let mut total = 0usize;
            body.clear();
            let ((), allocs) = Tracker::count(|| {
                for mut input in [&wire[..split], &wire[split..]] {
                    loop {
                        let event = framer
                            .decode(input, &limits, usize::MAX)
                            .expect("valid chunk split");
                        let rest = match event {
                            Fragment::Data {
                                bytes,
                                boundary,
                                rest,
                            } => {
                                if boundary == chunk::Boundary::End {
                                    ends += 1;
                                }
                                body.extend_from_slice(&bytes);
                                rest
                            }
                            Fragment::Trailer(consumed) => &input[consumed.get()..],
                            Fragment::Complete {
                                bytes: lines,
                                consumed,
                            } => {
                                assert!(
                                    consumed.get() > 0 && lines.len() <= consumed.get(),
                                    "complete fragment must make progress within the bytes it consumed"
                                );
                                complete += 1;
                                &input[consumed.get()..]
                            }
                            Fragment::More(used) => {
                                total += used;
                                input = &input[used..];
                                break;
                            }
                        };
                        assert!(rest.len() < input.len());
                        total += input.len() - rest.len();
                        input = rest;
                        if input.is_empty() || complete != 0 {
                            break;
                        }
                    }
                    assert!(input.is_empty());
                }
            });
            assert_eq!(ends, 2, "two declared chunks must end");
            assert_eq!(body, expected, "split {split}");
            assert_eq!(complete, 1, "split {split}");
            assert_eq!(total, wire.len());
            assert_eq!(allocs, 0);
        }
    }
}

#[test]
fn size_boundary() {
    let digits = [b'f'; size_of::<usize>() * 2];
    let limits = Limit::with_body(usize::MAX);
    let mut framer = Framer::new();
    framer
        .decode(&digits, &limits, 0)
        .expect("largest hex prefix");
    assert!(matches!(
        framer.decode(b"0", &limits, 0),
        Err(chunk::Error::Overflow {
            axis: Axis::Size,
            value: usize::MAX,
            added: 0,
        })
    ));
    framer.decode(b"\r\n", &limits, 0).expect("largest chunk");
    assert_eq!(framer.body_bytes(), usize::MAX);
}

#[test]
fn limits_differ() {
    for (wire, limit, axis, maximum) in [
        (
            b"2\r\nok\r\n0\r\n\r\n".as_slice(),
            Limit::with_body(1),
            Axis::Body,
            1,
        ),
        (
            b"1;extension=value\r\n",
            Limit::new(1024, usize::MAX, 4, 1024, 8),
            Axis::Line,
            4,
        ),
        (
            b"0\r\nX: y\r\n\r\n",
            Limit::new(1024, usize::MAX, 1024, 1024, 0),
            Axis::Fields,
            0,
        ),
    ] {
        let mut framer = Framer::new();
        assert_eq!(
            framer.decode(wire, &limit, usize::MAX).err(),
            Some(chunk::Error::Limit {
                axis,
                actual: maximum + 1,
                maximum,
            })
        );
        assert!(framer == Framer::new());
    }
}

#[test]
fn rejects_forbidden() {
    let limits = Limit::with_body(1024);
    let mut framer = Framer::new();
    assert!(matches!(
        framer.decode(b"0\r\nContent-Len", &limits, usize::MAX),
        Ok(Fragment::Trailer(consumed)) if consumed.get() == 14
    ));
    assert!(matches!(
        framer.decode(b"gth: 1\r\n\r\n", &limits, usize::MAX),
        Err(chunk::Error::Forbidden {
            offset: 17,
            field: chunk::ban::Field::ContentLength
        })
    ));
}

#[test]
fn bounds_data_only() {
    for (prefix, size, paused) in [
        (b"4000\r\n".as_slice(), chunks::DATA_BYTES, false),
        (b"1\r\n", 1, true),
    ] {
        let mut wire = Vec::with_capacity(prefix.len() + size + 7);
        wire.extend_from_slice(prefix);
        wire.resize(prefix.len() + size, b'x');
        wire.extend_from_slice(b"\r\n0\r\n\r\n");
        let tail = &wire[prefix.len()..];
        let limits = Limit::with_body(size);
        let mut framer = Framer::new();
        let mut input = wire.as_slice();
        if paused {
            assert!(matches!(
                framer.decode(input, &limits, 0),
                Ok(Fragment::More(used)) if used == prefix.len()
            ));
            input = tail;
            let before = framer;
            assert!(matches!(
                framer.decode(input, &limits, 0),
                Ok(Fragment::More(0))
            ));
            assert!(framer == before);
        }
        let (result, allocs) = Tracker::measure(|| framer.decode(input, &limits, size));
        assert_eq!(allocs, [0; 4]);
        let Fragment::Data {
            rest,
            bytes,
            boundary,
        } = result.expect("bounded chunk data")
        else {
            panic!("expected data")
        };
        assert_eq!(framer.body_bytes(), size);
        assert!(ptr::eq(rest, &tail[size..]));
        let bytes = bytes.into_storage();
        assert_eq!(bytes, &tail[..size]);
        assert_eq!(bytes.as_ptr(), tail.as_ptr());
        assert!(boundary == chunk::Boundary::End);
    }
}

#[test]
fn scan_keeps_prefix() {
    for (wire, body, trailers) in [
        (
            b"5\r\nhello\r\n0;done=yes\r\nX: y\r\nY: z\r\n\r\n".as_slice(),
            5,
            14,
        ),
        (b"0\r\n\r\n".as_slice(), 0, 2),
    ] {
        let mut pipeline = wire.to_vec();
        pipeline.extend_from_slice(b"NEXT");
        let limits = Limit::new(body, wire.len(), 1024, trailers as usize, 128);
        for split in 0..=wire.len() {
            let mut framer = Framer::new();
            let mut total = 0;
            for part in [&pipeline[..split], &pipeline[split..]] {
                let (result, allocs) = Tracker::measure(|| framer.scan(part, &limits));
                assert_eq!(allocs, [0; 4]);
                let prefix = result.expect("valid framing split {split}");
                assert_eq!(prefix.as_ptr(), part.as_ptr());
                assert_eq!(prefix, &wire[total..total + prefix.len()]);
                total += prefix.len();
                assert_eq!(
                    framer.trailers().map(|count| count.get()),
                    (total == wire.len()).then_some(trailers)
                );
            }
            assert_eq!(total, wire.len());
            assert_eq!(framer.body_bytes(), body);
            assert!(
                framer
                    .scan(b"", &limits)
                    .expect("completed scan")
                    .is_empty()
            );
            assert!(framer.trailers().is_some(), "wire must be complete");
            framer.reset();
            assert!(framer.trailers().is_none());
        }
    }
    for (limits, axis, actual, maximum) in [
        (Limit::new(0, 10, 1024, 8, 1), Axis::Wire, 11, 10),
        (Limit::new(0, 11, 1024, 7, 1), Axis::Trailer, 8, 7),
    ] {
        let mut framer = Framer::new();
        let _ = framer
            .scan(b"0\r\nX: y\r\n\r", &limits)
            .expect("trailer prefix");
        let before = framer;
        assert_eq!(
            framer.scan(b"\n", &limits),
            Err(chunk::Error::Limit {
                axis,
                actual,
                maximum
            })
        );
        assert!(framer == before, "rejected scan must not publish progress");
    }
}

#[test]
fn trailer_suffix() {
    let limits = Limit::with_body(0);
    for (prefix, tail, expected, ending) in [
        (
            chunks::TRAILER_PREFIX,
            chunks::TRAILER_SUFFIX,
            chunks::TRAILER_FIELD_SUFFIX,
            2,
        ),
        (
            b"0\r\nx-proof: yes\r\n\r",
            b"\nGET /ping HTTP/1.1\r\nHost: local\r\n\r\n",
            b"",
            1,
        ),
    ] {
        let mut framer = Framer::new();
        assert!(matches!(
            framer.decode(prefix, &limits, usize::MAX),
            Ok(Fragment::Trailer(used)) if used.get() == prefix.len()
        ));
        assert!(framer.trailers().is_none());
        let (result, allocs) = Tracker::measure(|| framer.decode(tail, &limits, usize::MAX));
        assert_eq!(allocs, [0; 4]);
        let used = expected.len() + ending;
        assert!(matches!(result, Ok(Fragment::Complete { consumed, bytes })
            if consumed.get() == used && bytes == expected && bytes.as_ptr() == tail.as_ptr()
        ));
        assert_eq!(framer.wire_bytes(), prefix.len() + used);
        assert_eq!(framer.body_bytes(), 0);
        assert_eq!(framer.trailers().map(|count| count.get()), Some(16));
    }
}

#[test]
fn body_outcomes() {
    for (wire, expected) in [
        (
            b"5\r\nhello\r\n0\r\n\r\n".as_slice(),
            Ok(Some(b"hello".as_slice())),
        ),
        (b"0\r\n\r\n", Ok(Some(b""))),
        (b"3\r\nabc\r\n4\r\ndefg\r\n0\r\n\r\n", Ok(Some(b"abcdefg"))),
        (b"a\r\n0123456789\r\n0\r\n\r\n", Ok(Some(b"0123456789"))),
        (b"A\r\n0123456789\r\n0\r\n\r\n", Ok(Some(b"0123456789"))),
        (b"5;ext=val\r\nhello\r\n0\r\n\r\n", Ok(Some(b"hello"))),
        (b"6\r\nab\r\ncd\r\n0\r\n\r\n", Ok(Some(b"ab\r\ncd"))),
        (b"5\r\nhel", Ok(None)),
        (b"5\r\nhello\r\n0\r\n", Ok(None)),
        (b"xyz\r\nhello\r\n0\r\n\r\n", Err(())),
        (b"FFFFFFFF\r\nhello\r\n0\r\n\r\n", Err(())),
        (b"5\r\nhello\r\n0\r\nmissing-colon\r\n\r\n", Err(())),
    ] {
        match Decoder::body(wire) {
            Ok(body) => assert_eq!(Ok(body.as_deref()), expected, "{wire:?}"),
            Err(Error::Framing(_)) => assert_eq!(Err(()), expected, "{wire:?}"),
            Err(error) => panic!("{wire:?}: {error:?}"),
        }
    }
}

fn try_take<'a>(decoder: &mut Decoder, input: &'a [u8]) -> Result<Event<'a>, Error> {
    Ok(decoder.decode(input)?.commit(decoder))
}

#[test]
fn completion_is_once() {
    let mut decoder = Decoder::with_limit(0);
    assert!(matches!(
        try_take(&mut decoder, b"0\r\n\r\n"),
        Ok(Event::Done { consumed, fields }) if consumed.get() == 5 && fields.section().is_empty()
    ));
    assert!(matches!(
        try_take(&mut decoder, b"next"),
        Ok(Event::NeedMore(None))
    ));
}

#[test]
fn body_alloc_fails() {
    assert!(matches!(
        Tracker::fail_after(0, || Decoder::body(chunks::ALLOCATION)),
        Err(Error::Allocation(o3::alloc::Error::Exhausted))
    ));
}

#[test]
fn segments() {
    let mut decoder = Decoder::with_limit(16);
    assert!(matches!(
        try_take(&mut decoder, b"10\r\nabc"),
        Ok(Event::Chunk { consumed, bytes: b"abc", boundary: chunk::Boundary::More })
            if consumed.get() == 7
    ));
    assert!(matches!(
        try_take(&mut decoder, b"defghijklmnop"),
        Ok(Event::Chunk { consumed, bytes: b"defghijklmnop", boundary: chunk::Boundary::End })
            if consumed.get() == 13
    ));
    assert!(matches!(
        decoder.decode(b"\r\n1\r\n"),
        Err(Error::Framing(chunk::Error::Limit {
            axis: Axis::Body,
            actual: 17,
            maximum: 16,
        }))
    ));
    assert!(matches!(
        try_take(&mut decoder, b"\r\n0\r\n\r\n"),
        Ok(Event::Done { consumed, fields }) if consumed.get() == 7 && fields.section().is_empty()
    ));
}

#[test]
fn every_split() {
    let wire = b"3;foo=bar\r\nabc\r\n4\r\ndefg\r\n0\r\nx-proof: yes\r\n\r\n";
    let mut body = Vec::with_capacity(7);
    for split in 0..=wire.len() {
        let mut decoder = Decoder::with_limit(7);
        let mut cursor = 0usize;
        body.clear();
        let mut done = false;
        for end in [split, wire.len()] {
            while cursor < end && !done {
                let event =
                    try_take(&mut decoder, &wire[cursor..end]).expect("valid trailer split");
                let used = match event {
                    Event::NeedMore(None) => break,
                    Event::NeedMore(Some(consumed)) => consumed,
                    Event::Chunk {
                        consumed, bytes, ..
                    } => {
                        body.extend_from_slice(bytes);
                        consumed
                    }
                    Event::Done { consumed, fields } => {
                        assert_eq!(fields.section(), b"x-proof: yes\r\n");
                        done = true;
                        consumed
                    }
                };
                cursor += used.get();
                assert!(cursor <= end);
            }
        }
        assert!(done, "decoder did not finish at split {split}");
        assert_eq!(cursor, wire.len(), "split {split}");
        assert_eq!(body, b"abcdefg", "split {split}");
    }
}

#[test]
fn extension_error_offsets() {
    let limits = Limit::with_body(1);
    for (wire, syntax) in chunks::SYNTAX_ERRORS {
        let offset = wire.len() - 1;
        let mut framer = Framer::new();
        let progress = framer
            .decode(&wire[..offset], &limits, usize::MAX)
            .expect("extension prefix");
        assert!(matches!(progress, Fragment::More(used) if used == offset));
        assert_eq!(
            framer.decode(&wire[offset..], &limits, usize::MAX).err(),
            Some(chunk::Error::Syntax {
                offset,
                syntax,
                actual: wire[offset],
            })
        );
    }
}
