use crate::common::h1::{fields, fields::Headers as _};
pub mod common;

use sark_core::{
    body::{Discarded, Policy as _},
    request::{Head, raw},
    route::Project,
};
use sark_http::{
    field::{
        head::{AcceptEncoding, MAX_HEADER_LINE_BYTES},
        metadata::map::record,
    },
    h1::{
        field::Cursor,
        head::{self, line::{self, Request, Version}, request::Coding},
        target,
    },
    request::{Fields as _, Slot as _, Form, Layout, Target, span::Span},
};

use crate::common::route::glue::{
    Captured, EncodingReq, Failure, Full, HdrReq, Minimal, ShortHdrReq, try_fields, try_request,
};

#[test]
fn defaults_header() {
    for (wire, value) in fields::ENCODINGS {
        let expected = value.map(|raw| AcceptEncoding::try_parse(raw).expect("owner admission"));
        let source = Request::parse(wire)
            .expect("request line syntax")
            .expect("complete request line");
        let block = try_fields::<HdrReq, false>(wire, Cursor::after(&source, 16).expect("field cursor"), source.version())
        .ok()
        .expect("header block syntax")
        .expect("complete absent-header block");
        assert_eq!(
            block.1.message.coding() == Coding::Gzip,
            expected.is_some_and(|value| value.gzip() != 0),
        );
        let span = source.target_span();
        let target = Target::from_span(Form::Path, span).expect("request path target");
        let owner =
            Head::bind(wire, Layout::new(target, None, Some(span))).expect("request head layout");
        // SAFETY: HdrReq parsed these headers from this exact retained input;
        // its generated parameter schema is the empty tuple.
        let request = unsafe { raw::Parsed::<_, HdrReq>::new(owner, (), block.0) };
        let parsed = <HdrReq as Project>::try_view(&request, Discarded::empty_at(&[]))
            .expect("absent header field falls back to default");
        assert_eq!(parsed.x_token, fields::DEFAULT);
        assert_eq!(parsed.encoding, expected);
    }
    assert!(matches!(
        try_request::<HdrReq>(fields::BAD_ENCODING, 16),
        Err(Failure::Head(head::Error::Field {
            cause: sark_http::field::head::Error::Value,
            ..
        }))
    ));
}

#[test]
fn captures_gzip() {
    let input: &[u8] = fields::GZIP;
    let parsed =
        match try_fields::<EncodingReq, false>(input, Cursor::fields(16), Version::Eleven) {
            Ok(Some(parsed)) => Some(parsed),
            _ => None,
        }
        .expect("valid Accept-Encoding header");
    let gzip = matches!(parsed.1.message.coding(), Coding::Gzip);
    let headers = parsed.0;

    assert!(gzip);
    assert_eq!(
        headers.captured(),
        Some(Span::checked(17, 4).expect("captured encoding span is representable"),),
    );
}

#[test]
fn scans_optional_headers() {
    let input = fields::GZIP;
    let version = Version::Eleven;
    let strict = try_fields::<Minimal, true>(input, Cursor::fields(16), version);
    let plain = try_fields::<Minimal, false>(input, Cursor::fields(16), version);
    assert!(matches!(strict, Ok(Some(head)) if head.1.message.coding() == Coding::Gzip));
    assert!(matches!(plain, Ok(Some(head)) if head.1.message.coding() == Coding::Plain));

    let malformed = b"Accept-Encoding: gzip;q=2\r\n\r\n";
    assert!(matches!(
        try_fields::<Minimal, false>(malformed, Cursor::fields(16), version),
        Ok(Some(_))
    ));
    assert!(matches!(
        try_fields::<Minimal, true>(malformed, Cursor::fields(16), version),
        Err(head::Error::Field {
            cause: sark_http::field::head::Error::Value,
            ..
        })
    ));
    let dupe = fields::DUPLICATE_EXPECT;
    assert!(matches!(
        try_fields::<Minimal, false>(dupe, Cursor::fields(16), Version::Eleven),
        Ok(Some(_))
    ));
    assert!(matches!(
        try_fields::<Full, false>(dupe, Cursor::fields(16), Version::Eleven),
        Ok(Some(_))
    ));
}

#[test]
fn checks_authority() {
    for wire in [fields::HOST.as_slice(), fields::ABSOLUTE, fields::OPTIONS] {
        assert!(matches!(
            try_request::<Minimal>(wire, 16),
            Ok(Some(_))
        ));
    }

    for wire in [
        fields::EMPTY.as_slice(),
        fields::EMPTY_HOST,
        fields::DUPLICATE_HOST,
        fields::USER_HOST,
        fields::TEXT_PORT,
        fields::ASTERISK,
        fields::USER_TARGET,
    ] {
        let result = try_request::<Minimal>(wire, 16);
        assert!(if wire.starts_with(fields::ASTERISK_PREFIX) {
            matches!(
                result,
                Err(Failure::Line(line::error::Request::Target(
                    target::Error::InvalidTarget,
                )))
            )
        } else {
            result.is_err()
        });
    }
}

#[test]
fn borrows_authority() {
    for (wire, expected) in [
        (fields::ORIGIN.as_slice(), fields::ORIGIN_HOST.as_slice()),
        (fields::TARGET, fields::TARGET_HOST),
    ] {
        let parsed = match try_request::<Minimal>(wire, 16) {
            Ok(Some(parsed)) => Some(parsed),
            _ => None,
        }
        .expect("valid request");
        let host = parsed
            .authority_in(wire)
            .expect("admitted authority span stays inside the ingress owner");

        assert_eq!(host, expected);
        let owner = wire.as_ptr_range();
        assert!(host.as_ptr() >= owner.start);
        assert!(host.as_ptr_range().end <= owner.end);
    }
}

#[test]
fn preserves_prefixes() {
    let wire = fields::PREFIXES;
    let head = Request::parse(wire)
        .expect("well-formed request line")
        .expect("complete request line");

    for end in head.end()..wire.len() {
        assert!(
            matches!(try_request::<Minimal>(&wire[..end], 16), Ok(None)),
            "prefix {end}"
        );
    }
    assert!(matches!(
        try_request::<Minimal>(wire, 16),
        Ok(Some(_))
    ));
}

#[test]
fn validates_header_value() {
    let input: &[u8] = fields::BARE_LF;
    assert!(
        matches!(
            try_fields::<HdrReq, false>(input, Cursor::fields(16), Version::Eleven),
            Err(head::Error::Value {
                offset: 13,
                actual: b'\n',
            })
        ),
        "a bare LF must not bypass value validation"
    );
}

#[test]
fn accepts_short_name() {
    let input: &[u8] = fields::SHORT;
    let parsed =
        match try_fields::<ShortHdrReq, false>(input, Cursor::fields(16), Version::Eleven) {
            Ok(Some(parsed)) => Some(parsed),
            _ => None,
        }
        .expect("valid short custom header");
    let headers = parsed.0;

    assert_eq!(
        headers.captured(),
        Some(Span::checked(4, 2).expect("short header span is representable"),),
    );
}

#[test]
fn dispatches_split_name() {
    let whole = HdrReq::span(record::Span::from_slice(fields::NAME))
        .expect("contiguous generated header slot");
    let split =
        HdrReq::span(record::Span::new(fields::NAME_FIRST, fields::NAME_LAST))
            .expect("split generated header slot");

    assert_eq!(whole.into_tag(), split.into_tag());
    let restored = <HdrReq as sark_http::request::Fields>::Header::from_tag(whole.into_tag())
        .expect("generated header slot");
    assert_eq!(restored.into_tag(), whole.into_tag());
}

#[test]
fn rejects_bad_values() {
    for block in [
        fields::LF_VALUE.as_slice(),
        fields::CR_VALUE,
        fields::NUL_VALUE,
        fields::BELL_VALUE,
        fields::DEL_VALUE,
    ] {
        assert!(
            try_fields::<Minimal, false>(block, Cursor::fields(16), Version::Eleven)
            .is_err()
        );
    }
}

#[test]
fn accepts_field_bytes() {
    assert!(matches!(
        try_fields::<Minimal, false>(fields::VALID, Cursor::fields(16), Version::Eleven),
        Ok(Some(_))
    ));
}

#[test]
fn scans_lane_edges() {
    let long = fields::AGENT.padded(64);
    assert!(matches!(
        try_fields::<Minimal, false>(&long, Cursor::fields(16), Version::Eleven),
        Ok(Some(_))
    ));

    let partial = fields::PARTIAL;
    assert!(matches!(
        try_fields::<Minimal, false>(partial, Cursor::fields(16), Version::Eleven),
        Ok(None)
    ));
}

#[test]
fn enforces_header_count() {
    assert!(matches!(
        try_fields::<Minimal, false>(fields::BLANK, Cursor::fields(0), Version::Eleven),
        Ok(Some(_))
    ));
    assert!(matches!(
        try_fields::<Minimal, false>(fields::HOST_LINE, Cursor::fields(0), Version::Eleven),
        Err(head::Error::Fields {
            actual: 1,
            limit: 0,
        })
    ));
}

#[test]
fn enforces_line_limit() {
    let block = fields::LONG.padded(MAX_HEADER_LINE_BYTES + 16);
    assert!(
        matches!(try_fields::<Minimal, false>(&block, Cursor::fields(16), Version::Eleven), Err(head::Error::Limit {
            observed,
            limit: MAX_HEADER_LINE_BYTES,
        }) if observed == block.len())
    );
}

#[test]
fn rejects_fold_aliases() {
    for input in [fields::CR_NAME.as_slice(), fields::FOLD_NAME] {
        assert!(
            try_fields::<HdrReq, false>(input, Cursor::fields(16), Version::Eleven)
                .is_err()
        );
    }
    assert!(matches!(
        try_fields::<HdrReq, false>(fields::MIXED_NAME, Cursor::fields(16), Version::Eleven),
        Ok(Some(_))
    ));
}
