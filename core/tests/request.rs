use sark::request;
use std::fmt;

#[test]
fn target() {
    use sark::request::Target;
    for byte in 0..=255u8 {
        let valid = byte.is_ascii_alphanumeric() || b"-._~!$&'()*+,;=:@/?".contains(&byte);
        assert_eq!(Target::parse(&[b'/', byte]).is_some(), valid, "{byte}");
        assert_eq!(
            Target::parse(&[b'/', b'?', byte]).is_some(),
            valid,
            "{byte}"
        );
    }
    let path = Target::parse(b"/%af?x=%3F?").expect("escapes");
    assert_eq!(path.path, b"/%af");
    assert_eq!(path.query, b"x=%3F?");
    for bad in ["", "path", "/%0", "/%gg", "/?%az"] {
        assert!(Target::parse(bad.as_bytes()).is_none());
    }
}

#[test]
fn entries() {
    for (input, pairs) in [
        ("a=1&b=2", &[("a", "1"), ("b", "2")][..]),
        ("&&a", &[("a", "")]),
        ("a==b", &[("a", "=b")]),
        ("a", &[("a", "")]),
        ("=x", &[("", "x")]),
        ("%61=1", &[("a", "1")]),
    ] {
        let mut entries = request::Entries::new(input.as_bytes());
        for (key, val) in pairs {
            let (name, value) = entries.next().expect("entry");
            assert!(name.is_named(key));
            assert_eq!(value.raw(), val.as_bytes());
        }
        assert!(entries.next().is_none());
    }
}

fn split(part: &[u8]) -> (&[u8], &[u8]) {
    let end = part.iter().position(|byte| *byte == b'=');
    let (name, rest) = part.split_at(end.unwrap_or(part.len()));
    (name, rest.get(1..).unwrap_or(b""))
}

#[test]
fn parts() {
    const BYTES: &[u8] = b"a=&%+\xc3";
    for head in ["", "key=a long value of a query&", "a+long%20name"] {
        for number in 0..BYTES.len().pow(5) {
            let mut input = head.as_bytes().to_vec();
            let mut rest = number;
            while rest != 0 {
                input.push(BYTES[rest % BYTES.len()]);
                rest /= BYTES.len();
            }
            let parts = input.split(|byte| *byte == b'&');
            let parts = parts.filter(|part| !part.is_empty()).map(split);
            let mut entries = request::Entries::new(&input);
            for (name, value) in parts {
                let found = entries.next().expect("entry");
                assert_eq!((found.0.raw(), found.1.raw()), (name, value));
                for (text, bytes) in [(found.0, name), (found.1, value)] {
                    let is_plain = matches!(text, request::Text::Plain(_));
                    let is_coded = |byte: &u8| matches!(byte, b'%' | b'+' | 128..);
                    assert_eq!(is_plain, !bytes.iter().any(is_coded));
                }
            }
            assert!(entries.next().is_none());
        }
    }
}

fn path(text: &str) -> request::Text<'_> {
    request::Text::new(text.as_bytes(), request::Code::Path)
}

#[test]
fn decode() {
    use std::{borrow::Cow, net::IpAddr};
    for (code, want) in [
        (request::Code::Line, "%2f+"),
        (request::Code::Path, "/+"),
        (request::Code::Form, "/ "),
    ] {
        let text = request::Text::new(b"%2f+", code);
        assert_eq!(&*text.decode().expect("decode"), want.as_bytes());
    }
    for text in ["%", "%0", "%ff%xy"] {
        assert_eq!(path(text).decode(), Err(request::Invalid::Escape));
    }
    assert_eq!(
        path("%ff").parse::<String, _>(),
        Err(request::Invalid::Utf8)
    );
    assert_eq!(path("%41").parse::<&[u8], _>(), Ok(b"%41".as_slice()));
    assert_eq!(path("%41").parse::<String, _>().as_deref(), Ok("A"));
    assert!(matches!(
        path("a").parse::<Cow<'_, str>, _>(),
        Ok(Cow::Borrowed("a"))
    ));
    assert_eq!(path("true").parse::<bool, _>(), Ok(true));
    assert_eq!(path("false").parse::<bool, _>(), Ok(false));
    assert_eq!(path("0").parse::<bool, _>(), Err(request::Invalid::Type));
    assert_eq!(path("-1.5").parse::<f64, _>(), Ok(-1.5));
    assert_eq!(
        path("10.0.0.7").parse::<IpAddr, _>(),
        Ok([10, 0, 0, 7].into())
    );
    assert_eq!(path("2").parse::<bool, _>(), Err(request::Invalid::Type));
}

fn limits<T>(min: T, max: T)
where
    T: std::str::FromStr + fmt::Debug + fmt::Display + Eq,
{
    for (value, step) in [(min, -1), (max, 1)] {
        let text = value.to_string();
        assert_eq!(path(&text).parse::<T, _>(), Ok(value));
        let outside = text.parse::<i128>().expect("integer") + step;
        assert_eq!(
            path(&outside.to_string()).parse::<T, _>(),
            Err(request::Invalid::Type)
        );
    }
    assert_eq!(path("7x").parse::<T, _>(), Err(request::Invalid::Type));
    assert_eq!(path("").parse::<T, _>(), Err(request::Invalid::Missing));
}

#[test]
fn numbers() {
    use o3::proof::range::{Between, Fitted};
    use sark::request::Param;
    use std::num::NonZero;
    limits(u8::MIN, u8::MAX);
    limits(u16::MIN, u16::MAX);
    limits(u32::MIN, u32::MAX);
    limits(u64::MIN, u64::MAX);
    limits(usize::MIN, usize::MAX);
    limits(i8::MIN, i8::MAX);
    limits(i16::MIN, i16::MAX);
    limits(i32::MIN, i32::MAX);
    limits(i64::MIN, i64::MAX);
    limits(isize::MIN, isize::MAX);
    assert_eq!(path("0007").parse::<u32, _>(), Ok(7));
    assert_eq!(path("%31").parse::<Option<u8>, _>(), Ok(Some(1)));
    assert_eq!(Option::<u8>::missing(), Ok(None));
    assert_eq!(
        path("0").parse::<NonZero<i8>, _>(),
        Err(request::Invalid::Type)
    );
    assert_eq!(
        path("4").parse::<Fitted<u8, Between<1, 3>>, _>(),
        Err(request::Invalid::Range)
    );
}

#[test]
fn media() {
    use sark::request::Media;
    assert!(Media::Json.is_named(Some(b"APPLICATION/JSON ; charset=UTF-8")));
    assert!(Media::Json.is_named(Some(b"application/problem+json")));
    assert!(Media::Form.is_named(Some(b"Application/X-WWW-Form-Urlencoded;charset=UTF-8")));
    for (named, is_json) in [
        ("application/json", true),
        (" application/json ;", true),
        ("application/json\t; charset=utf-8", true),
        ("application/vnd.api+json;ext=a", true),
        ("application/jsonp", false),
        ("application/json, text/plain", false),
        ("application/jso", false),
        ("+json", false),
        ("text/plain;+json", false),
        ("", false),
    ] {
        assert_eq!(
            Media::Json.is_named(Some(named.as_bytes())),
            is_json,
            "{named}"
        );
    }
    assert!(!Media::Form.is_named(Some(b"application/x-www-form-urlencode")));
    assert!(!Media::Form.is_named(None));
    assert!(!Media::Json.is_named(None));
    assert!(Media::Any.is_named(None));
}

#[test]
fn segment() {
    use sark::{
        reply::{Phrase, Sheet},
        request::Segment,
    };
    let word = path("%c3%a9").parse::<Segment<2>, _>().expect("two bytes");
    assert_eq!(word.as_str(), "é");
    let mut out = Sheet::default();
    out.run(word.text());
    assert_eq!(out.text(), word.as_ref());
    assert!(matches!(
        path("é").parse::<Segment<1>, _>(),
        Err(request::Invalid::Long)
    ));
    assert!(matches!(
        path("%ff").parse::<Segment<1>, _>(),
        Err(request::Invalid::Utf8)
    ));
}

#[test]
fn hex() {
    use sark::http::{Hex, Ticket};
    assert_eq!(path("00af").parse::<Hex<2>, _>().expect("hex").0, [0, 175]);
    for bad in ["0", "010", "AF", "gg"] {
        assert!(path(bad).parse::<Hex<1>, _>().is_err());
    }
    let ticket = Ticket::create().expect("entropy");
    let text = request::Text::new(ticket.as_ref(), request::Code::Line);
    let copy = text.parse::<Ticket, _>().expect("ticket");
    assert_eq!(copy.as_ref(), ticket.as_ref());
    assert!(path(&"A".repeat(64)).parse::<Ticket, _>().is_err());
    assert!(path("00").parse::<Ticket, _>().is_err());
}
