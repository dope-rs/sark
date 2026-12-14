use core::convert::Infallible;
use sark_core::{
    http::{
        field::{
            head::{Error, Qualities},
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
    },
    request::{Fields, Form, Layout, Slot as _, Target, Wire, span::Span},
};
use sark_core::{request::binding::Parsed, route::Project};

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

fn try_fields<R: Fields, const NEGOTIATE: bool>(input: &[u8]) -> Scanned<R::RawHeaders, R::Error> {
    try_scan::<R, NEGOTIATE>(input, Cursor::fields(16), Version::Eleven)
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
        let layout = Layout::new(target, None, Some(span));
        let request =
            Wire::try_bind::<HdrReq, _>(wire, layout, (), block.0).expect("request head layout");
        let mut body = ();
        let parsed = <HdrReq as Project<'_, &mut ()>>::try_view::<&[u8]>(&request, &mut body)
            .expect("absent header field falls back to default");
        assert_eq!(parsed.x_token, fields::DEFAULT);
        assert_eq!(parsed.encoding, expected);
    }
    assert!(matches!(
        try_fields::<HdrReq, false>(fields::BAD_ENCODING),
        Err(head::Error::Field {
            cause: Error::Value,
            ..
        })
    ));
}

#[test]
fn captures_headers() {
    let (gzip, fields) = try_fields::<EncodingReq, false>(fields::GZIP)
        .expect("encoding syntax")
        .expect("complete encoding");
    assert_eq!(fields.message.coding(), Coding::Gzip);
    assert_eq!(
        gzip.captured(),
        Some(Span::checked(17, 4).expect("encoding span"))
    );

    let (short, _) = try_fields::<ShortHdrReq, false>(fields::SHORT)
        .expect("one-letter header")
        .expect("complete header");
    assert_eq!(
        short.captured(),
        Some(Span::checked(4, 2).expect("short span"))
    );
}

#[test]
fn scans_optional_headers() {
    let strict = try_fields::<Minimal, true>(fields::GZIP);
    let plain = try_fields::<Minimal, false>(fields::GZIP);
    assert!(matches!(strict, Ok(Some(head)) if head.1.message.coding() == Coding::Gzip));
    assert!(matches!(plain, Ok(Some(head)) if head.1.message.coding() == Coding::Plain));
    assert!(matches!(
        try_fields::<Minimal, false>(fields::BAD_ENCODING),
        Ok(Some(_))
    ));
    assert!(matches!(
        try_fields::<Minimal, true>(fields::BAD_ENCODING),
        Err(head::Error::Field {
            cause: Error::Value,
            ..
        })
    ));
    let dupe = fields::DUPLICATE_EXPECT;
    assert!(matches!(try_fields::<Minimal, false>(dupe), Ok(Some(_))));
    assert!(matches!(try_fields::<Full, false>(dupe), Ok(Some(_))));
}

#[test]
fn validates_header_value() {
    assert!(matches!(
        try_fields::<HdrReq, false>(fields::BARE_LF),
        Err(head::Error::Value {
            offset: 13,
            actual: b'\n'
        })
    ));
}

#[test]
fn distinguishes_long_names() {
    use crate::common::route::glue::hygiene::headers;
    use sark_core::request::Prefix;

    let block = b"X-ToKeN-aBc: a\r\nx-token-AbcDeFg: b\r\n\r\n";
    for (wire, name) in [
        (block.as_slice(), b"x-token-abc".as_slice()),
        (&block[16..], b"x-token-abcdefg"),
    ] {
        for end in 0..=name.len() {
            let prefix = headers::Request::prefix(&wire[..end]);
            if end < 8 {
                assert!(matches!(prefix, Prefix::Short));
            } else {
                assert!(matches!(prefix, Prefix::Miss(8)));
            }
        }
        let slot = headers::Request::slice(name).expect("declared header");
        for input in [&wire[..=name.len()], wire] {
            assert!(matches!(
                headers::Request::prefix(input),
                Prefix::User(found, colon) if found.into_tag() == slot.into_tag() && colon == name.len()
            ));
        }
    }
    for input in [b"x-token-abz:".as_slice(), b"x-token-abcx:"] {
        assert!(matches!(headers::Request::prefix(input), Prefix::Miss(8)));
    }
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
fn rejects_fold_aliases() {
    for input in [fields::CR_NAME, fields::FOLD_NAME] {
        assert!(try_fields::<HdrReq, false>(input).is_err());
    }
    assert!(matches!(
        try_fields::<HdrReq, false>(fields::MIXED_NAME),
        Ok(Some(_))
    ));
}

#[test]
fn reports_field_span() {
    use o3::buffer::pool;
    use sark_core::decode::FieldError;
    use sark_core::{
        http::field::metadata::block,
        request::{query::Entries, span},
    };

    let storage = pool::Span::try_new(1).expect("field storage");
    let target = Entries::target(&storage, 0..0).expect("empty request target");
    let start = u32::MAX as usize;
    let fields = [(record::Entry::new(b"x-token", b""), start..start)];
    let result = Parsed::<_, HdrReq>::named::<false>(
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
