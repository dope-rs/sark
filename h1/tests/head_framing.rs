pub mod common;

use std::{convert::Infallible, num::NonZero, slice};

use common::head::{self, OWNED, Request, SETS};
use dope_test::alloc::Tracker;
use o3::buffer::storage::AllocError;
use sark_core::request::Wire;
use sark_h1::wire::{self, head::Cold};
use sark_http::{
    field::{
        head::{Error::ContentLength, Flags},
        text::IntError,
    },
    h1::{
        field::{Cursor, syntax},
        head::{
            Error, MAX_BYTES,
            line::{self, Version},
            request::Fields,
        },
        target,
    },
};
use sark_ws::upgrade::{self, request::Admission};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn setters_and_owner() {
    SETS.set(Vec::new());
    let mut input = b"GET / HTTP/1.1\r\nHost: local\r\nX-Count: once\r\nX-Other: ".to_vec();
    let line = line::Request::parse_with(input.as_slice(), u8::MAX)
        .expect("valid request line")
        .expect("complete request line");
    let mut cursor = Cursor::after(&line, 128).expect("field start");
    let (mut raw, mut permit, mut canon, mut flags) = (
        (),
        head::Admission::default(),
        Fields::default(),
        Flags::default(),
    );
    assert!(
        cursor
            .scan::<Request, head::Admission, false>(
                &mut raw,
                &mut permit,
                &mut canon,
                &mut flags,
                &input,
                line.version(),
            )
            .expect("valid field scan")
            .is_none()
    );
    let source = line
        .try_snapshot(NonZero::new(input.len()).expect("nonempty line"))
        .expect("owned fields");
    let mut header = Request::capture(source, cursor, permit, canon, flags);
    let values = SETS.take();
    assert_eq!(values.as_slice(), [b"once"]);
    SETS.set(values);
    input.fill(b'!');
    for byte in b"fragmented" {
        let base = header.cursor.next();
        assert!(
            <Wire as wire::raw::Storage<Request, line::Parts>>::resume::<head::Admission, false>(
                &mut header,
                slice::from_ref(byte),
                base,
            )
            .expect("valid field scan")
            .is_none()
        );
    }
    let base = header.cursor.next();
    let end = <Wire as wire::raw::Storage<Request, line::Parts>>::resume::<head::Admission, false>(
        &mut header,
        b"\r\n\r\n",
        base,
    )
    .expect("valid field scan")
    .expect("head end");
    assert_eq!(end.wire_len().get() as usize, header.source.as_ref().len());
    header
        .canonical
        .admit_target(
            header.source.request().plan(),
            header.source.request().version(),
            target::Policy::Require,
        )
        .expect("target");
    assert_eq!(header.admission.fields, 3);
    assert_eq!(
        header
            .admission
            .other
            .expect("field span")
            .get(header.source.as_ref()),
        Some(b"fragmented".as_slice()),
    );
    assert!(
        header
            .source
            .as_ref()
            .starts_with(b"GET / HTTP/1.1\r\nHost: local\r\nX-Count: once\r\n",)
    );
    assert_eq!(SETS.take().as_slice(), [b"once"]);
}

#[test]
fn captured_list_members() {
    let wire = head::CSV_FIELD;
    for split in Request::PREFIX.len()..=wire.len() {
        SETS.set(Vec::new());
        let line = line::Request::parse_with(&wire[..split], u8::MAX)
            .expect("valid request line")
            .expect("complete request line");
        let mut cursor = Cursor::after(&line, 128).expect("field start");
        let (mut raw, mut permit, mut canon, mut flags) =
            ((), (), Fields::default(), Flags::default());
        let result = cursor
            .scan::<Request, (), false>(
                &mut raw,
                &mut permit,
                &mut canon,
                &mut flags,
                &wire[..split],
                line.version(),
            )
            .expect("fields");
        if result.is_none() {
            let source = line
                .try_snapshot(NonZero::new(split).expect("nonempty prefix"))
                .expect("owned prefix");
            let mut header = Request::capture(source, cursor, permit, canon, flags);
            let base = header.cursor.next();
            assert!(
                <Wire as wire::raw::Storage<Request, line::Parts>>::resume::<(), false>(
                    &mut header,
                    &wire[split..],
                    base,
                )
                .expect("valid field scan")
                .is_some()
            );
        }
        assert_eq!(SETS.take().as_slice(), [b",gzip,"]);
    }
}

#[test]
fn bad_field_rejects() {
    SETS.set(Vec::new());
    let bytes = b"GET / HTTP/1.1\r\nHost: local\r\nContent-Length: ";
    let line = line::Request::parse_with(bytes, u8::MAX)
        .expect("valid request line")
        .expect("complete request line");
    assert!(matches!(
        Cold::try_new(&line).and_then(|mut cold| cold.read(bytes, line.end() + 1)),
        Err(Error::Syntax(syntax::Error::Invalid))
    ));
    let mut cursor = Cursor::after(&line, 128).expect("field start");
    let (mut raw, mut permit, mut canon, mut flags) = ((), (), Fields::default(), Flags::default());
    assert!(
        cursor
            .scan::<Request, (), false>(
                &mut raw,
                &mut permit,
                &mut canon,
                &mut flags,
                bytes,
                line.version(),
            )
            .expect("valid field scan")
            .is_none()
    );
    let source = line
        .try_snapshot(NonZero::new(bytes.len()).expect("nonempty prefix"))
        .expect("owned prefix");
    let mut header = Request::capture(source, cursor, permit, canon, flags);
    let base = header.cursor.next();
    assert!(matches!(
        <Wire as wire::raw::Storage<Request, line::Parts>>::resume::<(), false>(
            &mut header,
            b"invalid\r\n",
            base,
        ),
        Err(Error::Field {
            cause: ContentLength(IntError::InvalidByte),
            ..
        })
    ));
    assert!(SETS.take().is_empty());
}

#[test]
fn upgrade_order() {
    let allowed = Request::upgrade(false);
    let limit = Request::upgrade(true);
    let rejected = Request::bounded(64, 0);
    for (wire, expected, through) in head::INVALID_UPGRADES
        .into_iter()
        .map(|(wire, error)| (wire, Some(error), wire.len()))
        .chain([
            (
                allowed.as_slice(),
                Some(upgrade::Error::Connection),
                allowed.len(),
            ),
            (limit.as_slice(), None, limit.len()),
            (
                rejected.as_slice(),
                Some(upgrade::Error::Connection),
                Request::PREFIX.len(),
            ),
        ])
    {
        for split in Request::PREFIX.len()..=through {
            SETS.set(Vec::new());
            let line = line::Request::parse_with(&wire[..split], u8::MAX)
                .expect("valid request line")
                .expect("complete request line");
            let full = line::Request::parse_with(wire, u8::MAX)
                .expect("valid request line")
                .expect("complete request line");
            let mut cursor = Cursor::after(&line, 128).expect("field start");
            let (mut raw, mut permit, mut canon, mut flags) = (
                (),
                Admission::default(),
                Fields::default(),
                Flags::default(),
            );
            let measure = Tracker::begin();
            let result = cursor.scan::<Request, Admission, false>(
                &mut raw,
                &mut permit,
                &mut canon,
                &mut flags,
                &wire[..split],
                line.version(),
            );
            let result = match result {
                Ok(None) => {
                    let source = line
                        .try_snapshot(NonZero::new(split).expect("nonempty prefix"))
                        .expect("owned prefix");
                    let mut header = Request::capture(source, cursor, permit, canon, flags);
                    let base = header.cursor.next();
                    let result = <Wire as wire::raw::Storage<Request, line::Parts>>::resume::<
                        Admission,
                        false,
                    >(&mut header, &wire[split..], base);
                    permit = header.admission;
                    canon = header.canonical;
                    result
                }
                result => result,
            };
            let error: Error<Infallible, upgrade::Error> = match result {
                Err(error) => error,
                Ok(Some(_)) => {
                    let body = canon
                        .admit_target(full.plan(), full.version(), target::Policy::Require)
                        .expect("canonical target")
                        .body();
                    let error = permit
                        .finish(
                            full.method(),
                            full.target(),
                            full.version(),
                            body,
                            canon.routing.connection(),
                            &[],
                        )
                        .expect_err("invalid opening");
                    Error::Admission(error)
                }
                Ok(None) => panic!("invalid opening did not fail"),
            };
            let usage = measure.finish();
            assert!(usage.allocated_bytes < 32 * 1024 + 256, "{usage:?}");
            match expected {
                Some(expected) => {
                    assert!(matches!(error, Error::Admission(actual) if actual == expected))
                }
                None => assert!(matches!(
                    error,
                    Error::Fields {
                        actual: 129,
                        limit: 128
                    } | Error::Syntax(syntax::Error::TooMany)
                )),
            }
        }
    }
}

#[test]
fn transfer_coding() {
    for &(coding, allowed) in head::TRANSFER_CODINGS {
        let wire = Request::transfer(coding);
        for split in Request::TRANSFER_PREFIX.len()..=wire.len() {
            let line = line::Request::parse_with(&wire[..split], u8::MAX)
                .expect("valid request line")
                .expect("complete request line");
            let mut cursor = Cursor::after(&line, 128).expect("field start");
            let (mut raw, mut permit, mut canon, mut flags) =
                ((), (), Fields::default(), Flags::default());
            let result = cursor
                .scan::<Request, (), false>(
                    &mut raw,
                    &mut permit,
                    &mut canon,
                    &mut flags,
                    &wire[..split],
                    line.version(),
                )
                .expect("valid coding");
            if result.is_none() {
                let source = line
                    .try_snapshot(NonZero::new(split).expect("nonempty prefix"))
                    .expect("owned prefix");
                let mut header = Request::capture(source, cursor, permit, canon, flags);
                let base = header.cursor.next();
                assert!(
                    <Wire as wire::raw::Storage<Request, line::Parts>>::resume::<(), false>(
                        &mut header,
                        &wire[split..],
                        base,
                    )
                    .expect("valid field scan")
                    .is_some()
                );
                canon = header.canonical;
            }
            assert_eq!(!canon.message.has_other(), allowed);
        }
    }
}

#[test]
fn http10_ignores_upgrade() {
    let wire =
        b"GET / HTTP/1.0\r\nHost: local\r\nConnection: upgrade\r\nUpgrade: web socket\r\n\r\n";
    for split in [wire.len(), wire.len() - 8, wire.len() - 3] {
        SETS.set(Vec::new());
        let line = line::Request::parse_with(&wire[..split], u8::MAX)
            .expect("valid request line")
            .expect("complete request line");
        let mut cursor = Cursor::after(&line, 128).expect("field start");
        let (mut raw, mut permit, mut canon, mut flags) =
            ((), (), Fields::default(), Flags::default());
        let result = cursor
            .scan::<Request, (), false>(
                &mut raw,
                &mut permit,
                &mut canon,
                &mut flags,
                &wire[..split],
                line.version(),
            )
            .expect("HTTP/1.0 fields");
        if result.is_none() {
            let source = line
                .try_snapshot(NonZero::new(split).expect("nonempty prefix"))
                .expect("owned prefix");
            let mut header = Request::capture(source, cursor, permit, canon, flags);
            let base = header.cursor.next();
            assert!(
                <Wire as wire::raw::Storage<Request, line::Parts>>::resume::<(), false>(
                    &mut header,
                    &wire[split..],
                    base,
                )
                .expect("valid field scan")
                .is_some()
            );
            assert_eq!(header.source.request().version(), Version::Ten);
        }
        assert_eq!(SETS.take().as_slice(), [b"web socket"]);
    }
    SETS.set(Vec::new());
    let bytes = b"GET / HTTP/1.0\r\nHost: local\r\nUpgrade: web";
    let line = line::Request::parse_with(bytes, u8::MAX)
        .expect("valid request line")
        .expect("complete request line");
    let mut cursor = Cursor::after(&line, 128).expect("field start");
    let (mut raw, mut permit, mut canon, mut flags) = ((), (), Fields::default(), Flags::default());
    assert!(
        cursor
            .scan::<Request, (), false>(
                &mut raw,
                &mut permit,
                &mut canon,
                &mut flags,
                bytes,
                line.version(),
            )
            .expect("valid field scan")
            .is_none()
    );
    let source = line
        .try_snapshot(NonZero::new(bytes.len()).expect("nonempty prefix"))
        .expect("owned prefix");
    let mut header = Request::capture(source, cursor, permit, canon, flags);
    let base = header.cursor.next();
    assert!(matches!(
        <Wire as wire::raw::Storage<Request, line::Parts>>::resume::<(), false>(
            &mut header,
            b"\0socket\r\n\r\n",
            base,
        ),
        Err(Error::Syntax(syntax::Error::Value { actual: 0, .. }))
    ));
}

#[test]
fn whole_and_split() {
    SETS.set(Vec::new());
    for name in Request::LONG_FIELDS {
        for width in [8191, 8192, 8193] {
            let bytes = Request::long(width, name);
            for split in [
                bytes.len(),
                Request::PREFIX.len() + name.len(),
                bytes.len() - 3,
            ] {
                let line = line::Request::parse_with(&bytes[..split], u8::MAX)
                    .expect("valid request line")
                    .expect("complete request line");
                let mut cursor = Cursor::after(&line, 128).expect("field start");
                let (mut raw, mut permit, mut canon, mut flags) =
                    ((), (), Fields::default(), Flags::default());
                let result = cursor.scan::<Request, (), false>(
                    &mut raw,
                    &mut permit,
                    &mut canon,
                    &mut flags,
                    &bytes[..split],
                    line.version(),
                );
                let result = match result {
                    Ok(None) => {
                        let source = line
                            .try_snapshot(NonZero::new(split).expect("nonempty prefix"))
                            .expect("owned prefix");
                        let mut header = Request::capture(source, cursor, permit, canon, flags);
                        let base = header.cursor.next();
                        <Wire as wire::raw::Storage<Request, line::Parts>>::resume::<(), false>(
                            &mut header,
                            &bytes[split..],
                            base,
                        )
                    }
                    result => result,
                };
                assert!(if width <= 8192 {
                    matches!(result, Ok(Some(_)))
                } else if split == bytes.len() {
                    matches!(result, Err(Error::Limit { limit: 8192, .. }))
                } else if split == bytes.len() - 3 {
                    matches!(
                        result,
                        Err(Error::Limit {
                            observed: 8194,
                            limit: 8192
                        })
                    )
                } else {
                    matches!(result, Err(Error::Syntax(syntax::Error::TooLong)))
                });
            }
        }
    }
    assert!(SETS.take().is_empty());
}

#[test]
fn excludes_trailing() {
    let wire = [OWNED, b"\r\n"].concat();
    for left in [6, 3, 2, 1] {
        SETS.set(Vec::new());
        let (first, next) = wire.split_at(OWNED.len() - left);
        let line = line::Request::parse_with(first, u8::MAX)
            .expect("valid request line")
            .expect("complete request line");
        let mut cursor = Cursor::after(&line, 128).expect("field start");
        let (mut raw, mut permit, mut canon, mut flags) =
            ((), (), Fields::default(), Flags::default());
        assert!(
            cursor
                .scan::<Request, (), false>(
                    &mut raw,
                    &mut permit,
                    &mut canon,
                    &mut flags,
                    first,
                    line.version(),
                )
                .expect("valid field scan")
                .is_none()
        );
        let source = line
            .try_snapshot(NonZero::new(first.len()).expect("nonempty prefix"))
            .expect("owned prefix");
        let mut header = Request::capture(source, cursor, permit, canon, flags);
        let base = header.cursor.next();
        assert!(
            <Wire as wire::raw::Storage<Request, line::Parts>>::resume::<(), false>(
                &mut header,
                next,
                base,
            )
            .expect("valid field scan")
            .is_some()
        );
        assert_eq!(header.source.as_ref(), OWNED);
        assert_eq!(SETS.take().as_slice(), [b"once"]);
    }
}

#[test]
fn storage_before_fields() {
    let bytes = b"GET /pipeline HTTP/1.1\r\nHost: a";
    let mut suffix = [b'x'; 93];
    suffix[..9].copy_from_slice(b"\r\nX-Pad: ");
    suffix[89..].copy_from_slice(b"\r\n\r\n");
    for fail in [false, true] {
        let line = line::Request::parse_with(bytes, u8::MAX)
            .expect("valid request line")
            .expect("complete request line");
        let mut cursor = Cursor::after(&line, 128).expect("field start");
        let (mut raw, mut permit, mut canon, mut flags) =
            ((), (), Fields::default(), Flags::default());
        assert!(
            cursor
                .scan::<Request, (), false>(
                    &mut raw,
                    &mut permit,
                    &mut canon,
                    &mut flags,
                    bytes,
                    line.version(),
                )
                .expect("valid field scan")
                .is_none()
        );
        let source = line
            .try_snapshot(NonZero::new(bytes.len()).expect("nonempty prefix"))
            .expect("owned prefix");
        let mut header = Request::capture(source, cursor, permit, canon, flags);
        let base = header.cursor.next();
        if fail {
            suffix[2] = b' ';
            let outcome = Tracker::fail_after(0, || {
                <Wire as wire::raw::Storage<Request, line::Parts>>::resume::<(), false>(
                    &mut header,
                    &suffix,
                    base,
                )
            });
            assert!(matches!(
                outcome,
                Err(Error::Storage(AllocError::Exhausted(_)))
            ));
        } else {
            let (outcome, growth) = Tracker::count(|| {
                <Wire as wire::raw::Storage<Request, line::Parts>>::resume::<(), false>(
                    &mut header,
                    &suffix,
                    base,
                )
            });
            assert!(matches!(outcome, Ok(Some(_))));
            assert_eq!(growth, 1);
        }
    }
}

#[test]
fn bounds_head_length() {
    for extra in [0, 1] {
        let mut input = Request::field_block(MAX_BYTES + extra);
        if extra == 0 {
            input.resize(input.len() + MAX_BYTES, 0xa5);
        }
        let (mut raw, mut permit, mut canon, mut flags) =
            ((), (), Fields::default(), Flags::default());
        let result = Cursor::fields(128).scan::<Request, (), false>(
            &mut raw,
            &mut permit,
            &mut canon,
            &mut flags,
            &input,
            Version::Eleven,
        );
        assert!(if extra == 0 {
            matches!(result, Ok(Some(_)))
        } else {
            matches!(result, Err(Error::Length { len }) if len == MAX_BYTES + 1)
        });
    }
}

#[test]
fn bound_before_retention() {
    const LIMIT: usize = 16 * 1024;
    for extra in [0, 1] {
        let wire = Request::bounded(LIMIT, extra);
        for split in [16, LIMIT - 2, wire.len()] {
            let line = line::Request::parse_with(&wire[..split], u8::MAX)
                .expect("valid request line")
                .expect("complete request line");
            let mut cursor = Cursor::after(&line, 128).expect("field start");
            let (mut raw, mut permit, mut canon, mut flags) = (
                (),
                head::Admission::default(),
                Fields::default(),
                Flags::default(),
            );
            let (result, count) = Tracker::count(|| {
                cursor.scan::<Request, head::Admission, false>(
                    &mut raw,
                    &mut permit,
                    &mut canon,
                    &mut flags,
                    &wire[..split],
                    line.version(),
                )
            });
            assert_eq!(count, 0);
            let result = match result {
                Ok(None) => {
                    let source = line
                        .try_snapshot(NonZero::new(split).expect("nonempty prefix"))
                        .expect("owned prefix");
                    let mut header = Request::capture(source, cursor, permit, canon, flags);
                    let base = header.cursor.next();
                    let measure = Tracker::begin();
                    let result = <Wire as wire::raw::Storage<Request, line::Parts>>::resume::<
                        head::Admission,
                        false,
                    >(&mut header, &wire[split..], base);
                    let usage = measure.finish();
                    canon = header.canonical;
                    if extra == 0 {
                        assert_eq!(header.source.as_ref(), &wire[..LIMIT]);
                    } else {
                        assert!(usage.allocated_bytes < 2 * LIMIT + 256, "{usage:?}");
                    }
                    result
                }
                result => result,
            };
            if extra == 0 {
                assert!(matches!(result, Ok(Some(end)) if end.wire_len().get() as usize == LIMIT));
                let line = line::Request::parse_with(wire.as_slice(), u8::MAX)
                    .expect("valid request line")
                    .expect("complete request line");
                canon
                    .admit_target(line.plan(), line.version(), target::Policy::Require)
                    .expect("canonical target");
            } else {
                assert!(matches!(result, Err(Error::Length { len }) if len == wire.len()));
            }
        }
    }
}

#[test]
fn keeps_prefix_cursor() {
    SETS.set(Vec::new());
    for start in [4, 5, 8] {
        let (mut raw, mut permit, mut canon, mut flags) =
            ((), (), Fields::default(), Flags::default());
        let result = match start {
            4 => Cursor::fields(16).scan::<Request<4>, (), false>(
                &mut raw,
                &mut permit,
                &mut canon,
                &mut flags,
                head::PREFIX_HOST,
                Version::Eleven,
            ),
            5 => Cursor::fields(16).scan::<Request<5>, (), false>(
                &mut raw,
                &mut permit,
                &mut canon,
                &mut flags,
                head::PREFIX_HOST,
                Version::Eleven,
            ),
            _ => Cursor::fields(16).scan::<Request<8>, (), false>(
                &mut raw,
                &mut permit,
                &mut canon,
                &mut flags,
                head::PREFIX_LENGTH,
                Version::Eleven,
            ),
        };
        assert!(match start {
            4 => matches!(result, Ok(Some(_))),
            5 => matches!(
                result,
                Err(Error::Name {
                    offset: 5,
                    actual: b' '
                })
            ),
            _ => matches!(
                result,
                Err(Error::Field {
                    cause: ContentLength(IntError::InvalidByte),
                    ..
                })
            ),
        });
    }
    assert!(SETS.take().is_empty());
}
