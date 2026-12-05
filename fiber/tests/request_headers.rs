use crate::common::h1::{fields, fields::Headers as _};
pub mod common;

use sark_core::{
    request::{Head, raw},
    route::Project,
};
use sark_http::{
    field::{
        head::{Error, MAX_HEADER_LINE_BYTES, Qualities},
        metadata::map::record,
    },
    h1::{
        field::Cursor,
        head::{
            self,
            line::{Request, Version},
            request::Coding,
        },
    },
    request::{Fields, Form, Layout, Slot as _, Target, span::Span},
};

use crate::common::route::glue::{Captured, EncodingReq, Full, HdrReq, Minimal, ShortHdrReq};

#[test]
fn defaults_header() {
    for (wire, value) in fields::ENCODINGS {
        let expected = value.map(|raw| Qualities::try_parse(raw).expect("owner admission"));
        let source = Request::parse(wire)
            .expect("request line syntax")
            .expect("complete request line");
        let block = wire
            .try_scan::<HdrReq, false>(
                Cursor::after(&source, 16).expect("field cursor"),
                source.version(),
            )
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
        let mut body = ();
        let parsed = <HdrReq as Project<'_, &mut ()>>::try_view::<&[u8]>(&request, &mut body)
            .expect("absent header field falls back to default");
        assert_eq!(parsed.x_token, fields::DEFAULT);
        assert_eq!(parsed.encoding, expected);
    }
    assert!(matches!(
        fields::BAD_ENCODING.try_scan::<HdrReq, false>(Cursor::fields(16), Version::Eleven),
        Err(head::Error::Field {
            cause: Error::Value,
            ..
        })
    ));
}

#[test]
fn captures_gzip() {
    let input: &[u8] = fields::GZIP;
    let parsed = match input.try_scan::<EncodingReq, false>(Cursor::fields(16), Version::Eleven) {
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
    let strict = input.try_scan::<Minimal, true>(Cursor::fields(16), version);
    let plain = input.try_scan::<Minimal, false>(Cursor::fields(16), version);
    assert!(matches!(strict, Ok(Some(head)) if head.1.message.coding() == Coding::Gzip));
    assert!(matches!(plain, Ok(Some(head)) if head.1.message.coding() == Coding::Plain));

    let invalid = b"Accept-Encoding: gzip;q=2\r\n\r\n";
    assert!(matches!(
        invalid.try_scan::<Minimal, false>(Cursor::fields(16), version),
        Ok(Some(_))
    ));
    assert!(matches!(
        invalid.try_scan::<Minimal, true>(Cursor::fields(16), version),
        Err(head::Error::Field {
            cause: Error::Value,
            ..
        })
    ));
    let dupe = fields::DUPLICATE_EXPECT;
    assert!(matches!(
        dupe.try_scan::<Minimal, false>(Cursor::fields(16), Version::Eleven),
        Ok(Some(_))
    ));
    assert!(matches!(
        dupe.try_scan::<Full, false>(Cursor::fields(16), Version::Eleven),
        Ok(Some(_))
    ));
}

#[test]
fn validates_header_value() {
    let input: &[u8] = fields::BARE_LF;
    assert!(
        matches!(
            input.try_scan::<HdrReq, false>(Cursor::fields(16), Version::Eleven),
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
    let parsed = match input.try_scan::<ShortHdrReq, false>(Cursor::fields(16), Version::Eleven) {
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
    let split = HdrReq::span(record::Span::new(fields::NAME_FIRST, fields::NAME_LAST))
        .expect("split generated header slot");

    assert_eq!(whole.into_tag(), split.into_tag());
    let restored =
        <HdrReq as Fields>::Header::from_tag(whole.into_tag()).expect("generated header slot");
    assert_eq!(restored.into_tag(), whole.into_tag());
}

#[test]
fn enforces_header_count() {
    assert!(matches!(
        fields::BLANK.try_scan::<Minimal, false>(Cursor::fields(0), Version::Eleven),
        Ok(Some(_))
    ));
    assert!(matches!(
        fields::HOST_LINE.try_scan::<Minimal, false>(Cursor::fields(0), Version::Eleven),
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
        matches!(block.try_scan::<Minimal, false>(Cursor::fields(16), Version::Eleven), Err(head::Error::Limit {
            observed,
            limit: MAX_HEADER_LINE_BYTES,
        }) if observed == block.len())
    );
}

#[test]
fn rejects_fold_aliases() {
    for input in [fields::CR_NAME.as_slice(), fields::FOLD_NAME] {
        assert!(
            input
                .try_scan::<HdrReq, false>(Cursor::fields(16), Version::Eleven)
                .is_err()
        );
    }
    assert!(matches!(
        fields::MIXED_NAME.try_scan::<HdrReq, false>(Cursor::fields(16), Version::Eleven),
        Ok(Some(_))
    ));
}
