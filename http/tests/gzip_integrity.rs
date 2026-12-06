pub mod common;

use std::{array, convert::Infallible, iter, pin::Pin, time::Duration};

use common::response::{
    crc32,
    gzip::{BACKREF, EMPTY_LARGE_HINT, Encode as _, HEADER_LEN, Output as _},
};
use dope_core::driver::schedule::clock;
use dope_test::alloc::Tracker;
use o3::{
    base::cell::region::Token,
    buffer::{resident, storage::Owned},
};
use sark_http::payload::{
    compress::{
        Compression, Gzip,
        inflate::{self, Count, Error, HeaderFault, Plan},
    },
    crc32::Hasher,
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn reuses_decoder() {
    let mut encoder = Gzip::try_new().expect("encoder");
    let mut decoder = inflate::Gzip::default();
    for plain in [
        b"first gzip member".repeat(64),
        b"second gzip member".repeat(32),
    ] {
        let encoded = encoder.encode(&plain).expect("compressible member");
        let plan = Plan::try_segments(iter::once(encoded.as_ref()), plain.len()).expect("header");
        let mut output = Owned::try_with(plain.len()).expect("output");
        decoder
            .decode_plan(plan, output.initialized())
            .expect("member");
        assert_eq!(output.as_ref(), plain);
    }
}

#[test]
fn decodes_members() {
    let first = b"first member".repeat(64);
    let second = b"second member".repeat(32);
    let expected = [first.as_slice(), second.as_slice()].concat();
    let empty = b"".gzip();
    let encoded = [
        first.gzip().wrap(false).as_slice(),
        empty.as_slice(),
        second.gzip().wrap(true).as_slice(),
        empty.as_slice(),
    ]
    .concat();
    for width in [1, encoded.len()] {
        let mut output = Owned::try_with(expected.len()).expect("output");
        let target = output.initialized();
        let chunks = encoded
            .chunks(width)
            .flat_map(|bytes| [b"".as_slice(), bytes])
            .chain(iter::once(b"".as_slice()));
        let (result, allocs) = Tracker::usage(|| {
            let plan = Plan::try_segments(chunks, expected.len())?;
            inflate::Gzip::default().decode_plan(plan, target)
        });
        result.expect("members");
        assert_eq!(allocs, (0, 0));
        assert_eq!(output.as_ref(), expected);
    }
    inflate::Gzip::default()
        .decode(empty.chunks(1), Owned::default().initialized())
        .expect("empty member fits zero output");
}

#[test]
fn verifies_each_member() {
    let first = b"first".gzip();
    let second = b"second".gzip();
    let crc = Hasher::hash(b"second");
    for (offset, mask, written, error) in [
        (
            3,
            0x20,
            5,
            Error::Header {
                offset: Count::Exact(first.len() + 3),
                cause: HeaderFault::Flags { actual: 0x20 },
            },
        ),
        (
            second.len() - 8,
            1,
            11,
            Error::Checksum {
                expected: crc ^ 1,
                actual: crc,
            },
        ),
        (
            second.len() - 4,
            1,
            11,
            Error::Length {
                expected: 7,
                actual: 6,
            },
        ),
    ] {
        let mut encoded = [first.as_slice(), second.as_slice()].concat();
        encoded[first.len() + offset] ^= mask;
        let mut output = Owned::try_with(11).expect("output");
        let Err(failure) = inflate::Gzip::default().decode(encoded.chunks(1), output.initialized())
        else {
            panic!("corrupt second member");
        };
        assert_eq!((failure.error(), failure.written()), (error, written));
        assert!(output.is_empty());
    }
}

#[test]
fn resets_member_history() {
    let first = b"A".gzip();
    let mut second = b"AAA".gzip();
    second.splice(10..second.len() - 8, BACKREF.iter().copied());
    let encoded = [first, second].concat();
    let mut output = Owned::try_with(4).expect("output");
    let Err(failure) = inflate::Gzip::default().decode(encoded.chunks(2), output.initialized())
    else {
        panic!("backreference across members");
    };
    assert!(matches!(failure.error(), Error::Inflate { .. }));
    assert_eq!(failure.written(), 1);
    assert!(output.is_empty());
}

#[test]
fn grows_one_owner() {
    let mut expected = b"resident members".repeat(2);
    expected.push(b'!');
    let mut encoded = [expected.gzip(), b"".gzip()].concat();
    let mut domain = resident::Domain::new();
    Token::scope_pinned(Pin::new(&mut domain), |token, domain| {
        let budget = domain
            .get_mut()
            .try_budget(expected.len(), token.proof())
            .expect("budget");
        {
            let plan = Plan::try_segments(encoded.chunks(1), 0).expect("header");
            let output = inflate::Gzip::default()
                .decode_owned::<0, _, Infallible>(plan, 4096, &budget, &[])
                .expect("members");
            assert_eq!(output.as_ref(), expected);
            assert_eq!(budget.resident(), expected.len());
        }
        let trailer = encoded.len() - 8;
        encoded[trailer] ^= 1;
        let plan = Plan::try_segments(encoded.chunks(1), 0).expect("header");
        assert!(matches!(
            inflate::Gzip::default().decode_owned::<0, _, Infallible>(plan, 4096, &budget, &[]),
            Err(inflate::Checked::Work(inflate::DecodeError::Stream(failure)))
                if failure.error() == (Error::Checksum { expected: 1, actual: 0 })
                    && failure.written() == expected.len()
        ));
        assert_eq!(budget.resident(), 0);
    });
}

#[test]
fn bounds_unverified_hint() {
    let (encoded, hint) = EMPTY_LARGE_HINT;
    let mut domain = resident::Domain::new();
    Token::scope_pinned(Pin::new(&mut domain), |token, domain| {
        let budget = domain
            .get_mut()
            .try_budget(64 * 1024, token.proof())
            .expect("budget");
        let plan = Plan::try_segments(iter::once(encoded), hint).expect("header");
        assert!(matches!(
            inflate::Gzip::default().decode_owned::<0, _, Infallible>(plan, hint, &budget, &[]),
            Err(inflate::Checked::Work(inflate::DecodeError::Stream(failure)))
                if failure.written() == 0 && failure.error() == (Error::Length { expected: hint, actual: 0 })
        ));
        assert_eq!(budget.resident(), 0);
    });
}

#[test]
fn checked_windows() {
    let expected = (u16::MIN..=u16::MAX)
        .flat_map(u16::to_le_bytes)
        .collect::<Vec<_>>()
        .repeat(3);
    let encoded = expected.gzip();
    assert!(expected.len() > 64 * 1024 && encoded.len() > 64 * 1024);
    let mut domain = resident::Domain::new();
    Token::scope_pinned(Pin::new(&mut domain), |token, domain| {
        let budget = domain
            .get_mut()
            .try_budget(expected.len(), token.proof())
            .expect("resident budget");
        let hint = 64 * 1024 + 1;
        let plan = Plan::try_segments(iter::once(encoded.as_slice()), hint).expect("member header");
        let mut decoder = inflate::Gzip::default();
        let (output, allocs) = Tracker::count(|| {
            clock::Scope::run(|clock| {
                let check = clock::Check::new(clock.now().clamp_add(Duration::MAX), ());
                decoder.decode_owned(plan, expected.len(), &budget, &[check])
            })
        });
        let output = output.expect("checked decode crosses input and output windows");
        assert_eq!(output.as_ref(), expected);
        assert!(allocs <= 4, "capacity growth stays geometric");
    });
}

#[test]
fn preserves_header_errors() {
    let encoded = b"".gzip();
    for checksum in [false, true] {
        let wrapped = encoded.wrap(checksum);
        let failure = Plan::try_segments(wrapped[..HEADER_LEN - 1].chunks(1), 0)
            .err()
            .expect("unterminated comment");
        assert_eq!(
            failure.error(),
            Error::Eof {
                part: inflate::Part::Comment,
                offset: Count::Exact(HEADER_LEN - 1),
            }
        );
        assert_eq!(failure.written(), 0);
    }
    let mut wrapped = encoded.wrap(true);
    let actual = u16::from_le_bytes([wrapped[HEADER_LEN], wrapped[HEADER_LEN + 1]]);
    wrapped[HEADER_LEN] ^= 1;
    let failure = Plan::try_segments(wrapped.chunks(1), 0)
        .err()
        .expect("incorrect FHCRC");
    assert_eq!(
        failure.error(),
        Error::Header {
            offset: Count::Exact(HEADER_LEN),
            cause: HeaderFault::Checksum {
                expected: actual ^ 1,
                actual
            },
        }
    );
    assert_eq!(failure.written(), 0);
}

#[test]
fn preserves_errors() {
    let plain = b"typed gzip failure".repeat(128);
    let mut encoded = plain.gzip();
    let length = plain.len();
    let short = length - 1;
    let mut output = Owned::try_with(short).expect("output");
    for (hint, written, error) in [
        (
            length,
            0,
            Error::Length {
                expected: length,
                actual: short,
            },
        ),
        (
            0,
            short,
            Error::Output {
                capacity: short,
                written: short,
            },
        ),
    ] {
        let plan = Plan::try_segments(encoded.chunks(3), hint).expect("header");
        let Err(failure) = inflate::Gzip::default().decode_plan(plan, output.initialized()) else {
            panic!("short output");
        };
        assert_eq!((failure.error(), failure.written()), (error, written));
        assert!(output.is_empty());
    }
    encoded.extend_from_slice(&[0xaa, 0xbb, 0xcc]);
    let mut output = Owned::try_with(length).expect("output");
    let Err(failure) = inflate::Gzip::default().decode(encoded.chunks(7), output.initialized())
    else {
        panic!("trailing input");
    };
    assert_eq!(
        failure.error(),
        Error::Trailing {
            bytes: Count::Exact(3)
        }
    );
    assert_eq!(failure.written(), length);
    assert!(output.is_empty());
}

#[test]
fn streams_ieee() {
    assert_eq!(Hasher::hash(b"123456789"), 0xcbf4_3926);
    for offset in [0, 1, 15] {
        let data: [u8; 4111] = array::from_fn(|index| {
            (index.wrapping_sub(offset) as u8)
                .wrapping_mul(197)
                .wrapping_add(29)
        });
        for (len, expected) in crc32::VECTORS {
            let bytes = &data[offset..offset + len];
            assert_eq!(Hasher::hash(bytes), expected);
            for width in [1, 7, 16, 63, 64, 127, 128, 257] {
                let mut state = Hasher::new();
                for chunk in bytes.chunks(width) {
                    state.update(chunk);
                }
                state.update(&[]);
                assert_eq!(state.finalize(), expected);
            }
        }
    }
}
