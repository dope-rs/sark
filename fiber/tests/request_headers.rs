pub mod common;

use core::convert::Infallible;
use sark_core::{
    request::raw::{self, Head},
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
            request::{self, Coding},
        },
    },
    request::{Fields, Form, Layout, Slot as _, Target, span::Span},
};

use crate::common::{
    h1::fields,
    route::glue::{Captured, EncodingReq, Full, HdrReq, Minimal, ShortHdrReq},
};

type Scanned<H, E> = Result<Option<(H, request::Fields)>, head::Error<E, Infallible>>;

fn try_scan<R: Fields, const NEGOTIATE: bool>(
    input: &[u8],
    mut cursor: Cursor,
    version: Version,
) -> Scanned<R::RawHeaders, R::Error> {
    let mut raw = R::RawHeaders::default();
    let mut fields = request::Fields::default();
    let end = cursor.scan::<R, (), NEGOTIATE>(
        &mut raw,
        &mut (),
        &mut fields,
        &mut Default::default(),
        input,
        version,
    )?;
    Ok(end.map(|_| (raw, fields)))
}

#[test]
fn defaults_header() {
    for (wire, value) in fields::ENCODINGS {
        let expected = value.map(|raw| Qualities::try_parse(raw).expect("owner admission"));
        let source = Request::parse(wire)
            .expect("request line syntax")
            .expect("complete request line");
        let block = try_scan::<HdrReq, false>(
            wire,
            Cursor::after(&source, 16).expect("field cursor"),
            source.version(),
        )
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
        try_scan::<HdrReq, false>(fields::BAD_ENCODING, Cursor::fields(16), Version::Eleven),
        Err(head::Error::Field {
            cause: Error::Value,
            ..
        })
    ));
}

#[test]
fn captures_gzip() {
    let input: &[u8] = fields::GZIP;
    let parsed = match try_scan::<EncodingReq, false>(input, Cursor::fields(16), Version::Eleven) {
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
    let strict = try_scan::<Minimal, true>(input, Cursor::fields(16), version);
    let plain = try_scan::<Minimal, false>(input, Cursor::fields(16), version);
    assert!(matches!(strict, Ok(Some(head)) if head.1.message.coding() == Coding::Gzip));
    assert!(matches!(plain, Ok(Some(head)) if head.1.message.coding() == Coding::Plain));

    let invalid = fields::BAD_ENCODING;
    assert!(matches!(
        try_scan::<Minimal, false>(invalid, Cursor::fields(16), version),
        Ok(Some(_))
    ));
    assert!(matches!(
        try_scan::<Minimal, true>(invalid, Cursor::fields(16), version),
        Err(head::Error::Field {
            cause: Error::Value,
            ..
        })
    ));
    let dupe = fields::DUPLICATE_EXPECT;
    assert!(matches!(
        try_scan::<Minimal, false>(dupe, Cursor::fields(16), Version::Eleven),
        Ok(Some(_))
    ));
    assert!(matches!(
        try_scan::<Full, false>(dupe, Cursor::fields(16), Version::Eleven),
        Ok(Some(_))
    ));
}

#[test]
fn validates_header_value() {
    let input: &[u8] = fields::BARE_LF;
    assert!(
        matches!(
            try_scan::<HdrReq, false>(input, Cursor::fields(16), Version::Eleven),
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
    let parsed = match try_scan::<ShortHdrReq, false>(input, Cursor::fields(16), Version::Eleven) {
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
        try_scan::<Minimal, false>(fields::BLANK, Cursor::fields(0), Version::Eleven),
        Ok(Some(_))
    ));
    assert!(matches!(
        try_scan::<Minimal, false>(fields::HOST_LINE, Cursor::fields(0), Version::Eleven),
        Err(head::Error::Fields {
            actual: 1,
            limit: 0,
        })
    ));
}

#[test]
fn enforces_line_limit() {
    let mut block = b"X-Long: ".to_vec();
    block.resize(block.len() + MAX_HEADER_LINE_BYTES + 16, b'a');
    block.extend_from_slice(b"\r\n\r\n");
    assert!(
        matches!(try_scan::<Minimal, false>(&block, Cursor::fields(16), Version::Eleven), Err(head::Error::Limit {
            observed,
            limit: MAX_HEADER_LINE_BYTES,
        }) if observed == block.len())
    );
}

#[test]
fn rejects_fold_aliases() {
    for input in [fields::CR_NAME.as_slice(), fields::FOLD_NAME] {
        assert!(try_scan::<HdrReq, false>(input, Cursor::fields(16), Version::Eleven).is_err());
    }
    assert!(matches!(
        try_scan::<HdrReq, false>(fields::MIXED_NAME, Cursor::fields(16), Version::Eleven),
        Ok(Some(_))
    ));
}

#[test]
fn reports_field_span() {
    use o3::buffer::pool;
    use sark_core::decode::FieldError;
    use sark_http::field::metadata::{block, section::storage::Bytes};
    use sark_http::request::{query::Entries, span};

    let storage = pool::Span::try_new(1).expect("field storage");
    let target = Entries::target(&storage, 0..0).expect("empty request target");
    let start = u32::MAX as usize;
    let fields = [(record::Entry::new(b"x-token", b""), start..start)];
    let result = raw::Parsed::<Head<Bytes>, HdrReq>::named::<false>(
        &mut Default::default(),
        fields.into_iter(),
        &mut None,
        block::Form::Path,
        &target,
        0,
    );
    assert!(
        matches!(result, Err(FieldError::Span(span::Error::Bounds { start: offset, len: 0 })) if offset == start)
    );
}
