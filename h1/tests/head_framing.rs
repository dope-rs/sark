pub mod common;

use std::{convert::Infallible, slice};

use common::head::{self, EXPECTED, OWNED, Request, Scan, Setup};
use dope::manifold::network::conn::Stated;
use dope_test::alloc::Tracker;
use o3::buffer::storage::{AllocError, alloc::Error::Allocation};
use sark_h1::wire::{head::Cold, parsing::Rejection};
use sark_http::{
    field::{head::Error::ContentLength, text::IntError},
    h1::{
        codec::canned,
        field::syntax,
        head::{Error, line::Version},
        target,
    },
    payload::response::Method,
};
use sark_ws::upgrade::{self, request::Admission};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn setters_and_owner() -> Result<(), Setup> {
    EXPECTED.set(Some(b"once"));
    let mut input = b"GET / HTTP/1.1\r\nHost: local\r\nX-Count: once\r\nX-Other: ".to_vec();
    let mut header = Scan::<head::Admission>::try_new(Request::line(input.as_slice())?)?
        .pending()
        .expect("partial head");
    assert_eq!(EXPECTED.get(), None);
    input.fill(b'!');
    for byte in b"fragmented" {
        assert!(
            header
                .resume::<false>(slice::from_ref(byte))
                .expect("valid field scan")
                .is_none()
        );
    }
    let end = header
        .resume::<false>(b"\r\n\r\n")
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
    Ok(())
}

#[test]
fn bad_field_rejects() -> Result<(), Setup> {
    let bytes = b"GET / HTTP/1.1\r\nHost: local\r\nContent-Length: ";
    let line = Request::line(bytes.as_slice())?;
    for (input, base) in [(bytes.as_slice(), line.end() + 1), (b"GET", 0)] {
        assert!(matches!(
            Cold::try_new(&line).and_then(|mut cold| cold.read(input, base)),
            Err(Error::Syntax(syntax::Error::Invalid))
        ));
    }
    let mut header = Scan::<()>::try_new(line)?.pending().expect("partial head");
    assert!(matches!(
        header.resume::<false>(b"invalid\r\n"),
        Err(Error::Field {
            cause: ContentLength(IntError::InvalidByte),
            ..
        })
    ));
    Ok(())
}

#[test]
fn upgrade_order() -> Result<(), Setup> {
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
        let full = Request::line(wire)?;
        let field = (wire == head::CSV_FIELD).then_some(b",gzip,".as_slice());
        for split in Request::PREFIX.len()..=through {
            EXPECTED.set(field);
            let scan = Scan::<Admission>::try_new(Request::line(&wire[..split])?)?;
            let measure = Tracker::begin();
            let result = scan.complete(&wire[split..]);
            if field.is_some() {
                assert!(result.is_ok());
            }
            let error = match result {
                Err(error) => error,
                Ok((canon, permit)) => {
                    let body = canon
                        .admit_target(full.plan(), full.version(), target::Policy::Require)
                        .expect("canonical target")
                        .body();
                    let Err(error) = permit.finish(
                        full.method(),
                        full.target(),
                        full.version(),
                        body,
                        canon.routing.connection(),
                        &[],
                    ) else {
                        panic!("invalid opening")
                    };
                    Error::Admission(error)
                }
            };
            let usage = measure.finish();
            assert_eq!(EXPECTED.get(), None);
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
    Ok(())
}

#[test]
fn rejection_causes() {
    use sark_core::{
        body::{self, credit},
        route::Reject,
    };
    use sark_h1::wire::{Failure, output};
    use sark_http::payload::compress;

    let limit = credit::Error::ByteLimit {
        scope: credit::Scope::Request,
        actual: 2,
        limit: 1,
    };
    for (reason, body, cause) in [
        (
            Failure::BadRequest.reason(),
            canned::BAD_REQUEST,
            Stated::Protocol,
        ),
        (
            Failure::Route(Reject::BadRequest).reason(),
            canned::BAD_REQUEST,
            Stated::Application,
        ),
        (
            Failure::Output(output::Error::Compression(compress::Error::Exhausted)).reason(),
            canned::SERVICE_UNAVAILABLE,
            Stated::Capacity,
        ),
        (
            Failure::Route(Reject::Unavailable).reason(),
            canned::SERVICE_UNAVAILABLE,
            Stated::Application,
        ),
        (
            Failure::Admission(body::Error::Credit(limit)).reason(),
            canned::BAD_REQUEST,
            Stated::Capacity,
        ),
        (
            Failure::task_credit(limit),
            canned::PAYLOAD_TOO_LARGE,
            Stated::Capacity,
        ),
    ] {
        assert!(reason.body == body);
        assert_eq!(reason.cause, cause);
    }
}

#[test]
fn transfer_coding() -> Result<(), Setup> {
    for &(coding, allowed) in head::TRANSFER_CODINGS {
        let wire = Request::transfer(coding);
        for split in Request::TRANSFER_PREFIX.len()..=wire.len() {
            let line = Request::line(&wire[..split])?;
            let (canon, ()) = Scan::<()>::try_new(line)?
                .complete(&wire[split..])
                .expect("valid coding");
            let routed = canon
                .try_admit::<Infallible, Infallible, ()>(&line, Method::from_bytes(line.method()));
            if allowed {
                use sark_http::h1::framing::RequestBody;
                assert!(matches!(routed, Ok(plan) if plan.framing.body() == RequestBody::Chunked));
                continue;
            }
            assert!(matches!(routed, Err(Error::UnsupportedTransferEncoding)));
            if split == wire.len() {
                let routed = routed.err().map(Rejection::from);
                for reply in [routed, Cold::rejection(&line)] {
                    let Some(Rejection::Close(reason)) = reply else {
                        panic!("expected rejection");
                    };
                    assert!(reason.body == canned::NOT_IMPLEMENTED);
                    assert_eq!(reason.cause, Stated::Protocol);
                }
            }
        }
    }
    Ok(())
}

#[test]
fn http10_ignores_upgrade() -> Result<(), Setup> {
    let wire =
        b"GET / HTTP/1.0\r\nHost: local\r\nConnection: upgrade\r\nUpgrade: web socket\r\n\r\n";
    for split in [wire.len(), wire.len() - 8, wire.len() - 3] {
        EXPECTED.set(Some(b"web socket"));
        let line = Request::line(&wire[..split])?;
        assert_eq!(line.version(), Version::Ten);
        Scan::<()>::try_new(line)?
            .complete(&wire[split..])
            .expect("HTTP/1.0 fields");
        assert_eq!(EXPECTED.get(), None);
    }
    let bytes = b"GET / HTTP/1.0\r\nHost: local\r\nUpgrade: web";
    let mut header = Scan::<()>::try_new(Request::line(bytes.as_slice())?)?
        .pending()
        .expect("partial head");
    assert!(matches!(
        header.resume::<false>(b"\0socket\r\n\r\n"),
        Err(Error::Syntax(syntax::Error::Value { actual: 0, .. }))
    ));
    Ok(())
}

#[test]
fn whole_and_split() -> Result<(), Setup> {
    for name in Request::LONG_FIELDS {
        for width in [8191, 8192, 8193] {
            let bytes = Request::long(width, name);
            for split in [
                bytes.len(),
                Request::PREFIX.len() + name.len(),
                bytes.len() - 3,
            ] {
                let scan = Scan::<()>::try_new(Request::line(&bytes[..split])?)?;
                let result = scan.complete(&bytes[split..]);
                assert!(if width <= 8192 {
                    result.is_ok()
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
    Ok(())
}

#[test]
fn cold_split_lf() -> Result<(), Setup> {
    let base = OWNED.len() - 3;
    let first = &OWNED[..base];
    let line = Request::line(first)?;
    let measure = Tracker::begin();
    assert!(Cold::rejection(&line).is_none());
    assert_eq!(measure.finish().allocated_bytes, 0);
    for tail in [b"\nAB".as_slice(), b"!"] {
        let mut cold = Cold::try_new(&line).expect("field start");
        assert!(matches!(cold.read(first, 0), Ok(None)));
        assert!(matches!(cold.read(b"\n", base), Ok(None)));
        assert!(matches!(cold.read(b"\r", base + 1), Ok(None)));
        let result = cold.read(tail, base + 2);
        if tail[0] == b'\n' {
            assert!(
                matches!(result, Ok(Some(end)) if end.wire_len().get() as usize == OWNED.len())
            );
        } else {
            assert!(matches!(
                result,
                Err(Error::Syntax(syntax::Error::Ending { offset, actual: b'!' }))
                    if offset == base + 2
            ));
        }
    }
    Ok(())
}

#[test]
fn excludes_trailing() -> Result<(), Setup> {
    let wire = [OWNED, b"\r\n"].concat();
    for left in [6, 3, 2, 1] {
        EXPECTED.set(Some(b"once"));
        let (first, next) = wire.split_at(OWNED.len() - left);
        let mut header = Scan::<()>::try_new(Request::line(first)?)?
            .pending()
            .expect("partial head");
        assert!(
            header
                .resume::<false>(next)
                .expect("valid field scan")
                .is_some()
        );
        assert_eq!(header.source.as_ref(), OWNED);
        assert_eq!(EXPECTED.get(), None);
    }
    Ok(())
}

#[test]
fn storage_before_fields() -> Result<(), Setup> {
    let bytes = b"GET /pipeline HTTP/1.1\r\nHost: a";
    let mut suffix = [b'x'; 93];
    suffix[..9].copy_from_slice(b"\r\nX-Pad: ");
    suffix[89..].copy_from_slice(b"\r\n\r\n");
    let line = Request::line(bytes.as_slice())?;
    for fail in [false, true] {
        let mut header = Scan::<()>::try_new(line)?.pending().expect("partial head");
        if fail {
            suffix[2] = b' ';
            let outcome = Tracker::fail_after(0, || header.resume::<false>(&suffix));
            assert!(matches!(
                outcome,
                Err(Error::Storage(AllocError::Alloc(Allocation(_))))
            ));
        } else {
            let (outcome, growth) = Tracker::count(|| header.resume::<false>(&suffix));
            assert!(matches!(outcome, Ok(Some(_))));
            assert_eq!(growth, 1);
        }
    }
    Ok(())
}

#[test]
fn bound_before_retention() -> Result<(), Setup> {
    const LIMIT: usize = 16 * 1024;
    for extra in [0, 1] {
        let wire = Request::bounded(LIMIT, extra);
        for split in [16, LIMIT - 2, wire.len()] {
            let line = Request::line(&wire[..split])?;
            let mut scan = Scan::<head::Admission>::try_new(line)?;
            let (result, count) = Tracker::count(|| scan.read());
            assert_eq!(count, 0);
            let mut canon = scan.canonical;
            let result = match result {
                Ok(None) => {
                    let mut header = scan.capture().expect("owned prefix");
                    let measure = Tracker::begin();
                    let result = header.resume::<false>(&wire[split..]);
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
                canon
                    .admit_target(line.plan(), line.version(), target::Policy::Require)
                    .expect("canonical target");
            } else {
                assert!(matches!(result, Err(Error::Length { len }) if len == wire.len()));
            }
        }
    }
    Ok(())
}
