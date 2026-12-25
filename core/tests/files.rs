pub mod common;

use crate::common::desk;
use sark::{files, head, reply, request};
use std::rc;

const CHANGED: u64 = 1_700_000_000;
const DATE: &str = "Tue, 14 Nov 2023 22:13:20 GMT";
const EARLY: &str = "Tue, 14 Nov 2023 22:13:19 GMT";
const LATE: &str = "Tue, 14 Nov 2023 22:13:21 GMT";

fn name(text: &str) -> Result<files::Name, request::Invalid> {
    use sark::request::{Code, Text};
    Text::new(text.as_bytes(), Code::Path).parse()
}

#[test]
fn names() {
    use sark::files::Named;
    for (text, path) in [
        ("a.js", "a.js"),
        ("css/main.css", "css/main.css"),
        ("icons/add%20+.png", "icons/add +.png"),
        (".well-known/acme", ".well-known/acme"),
        ("%ff", "\u{fffd}"),
        (
            "assets/a-name-that-is-longer-than-the-place-for-short-ones-0123456789.min.js",
            "assets/a-name-that-is-longer-than-the-place-for-short-ones-0123456789.min.js",
        ),
    ] {
        let name = name(text).expect("name");
        assert_eq!(name.path().expect("path").as_bytes(), name.text());
        assert_eq!(String::from_utf8_lossy(name.text()), path);
    }
    let long = "x".repeat(256);
    let deep = "x/".repeat(2048) + "x";
    for text in [
        "",
        "/",
        "a//b",
        "a/",
        "/a",
        ".",
        "..",
        "a/../b",
        "%2e%2e/a",
        "a%2Fb",
        ".env",
        ".git/config",
        "a/.git/config",
        "a%00b",
        &long,
        &deep,
    ] {
        assert!(name(text).expect("text").path().is_none(), "{text}");
    }
    for text in ["%", "a%2", "%zz/a"] {
        assert_eq!(name(text).err(), Some(request::Invalid::Escape), "{text}");
    }
}

/// what a request may name, told letter by letter
fn told(text: &str) -> Result<Option<Vec<u8>>, request::Invalid> {
    let mut whole = Vec::new();
    let mut is_ours = true;
    for (at, part) in text.split('/').enumerate() {
        let mut name = Vec::new();
        let mut rest = part.as_bytes();
        while let [letter, tail @ ..] = rest {
            rest = tail;
            name.push(if *letter == b'%' {
                let code = tail.get(..2).and_then(|code| str::from_utf8(code).ok());
                let code = code.filter(|code| code.bytes().all(|byte| byte.is_ascii_hexdigit()));
                rest = tail.get(2..).unwrap_or_default();
                let code = code.ok_or(request::Invalid::Escape)?;
                u8::from_str_radix(code, 16).expect("two figures")
            } else {
                *letter
            });
        }
        let is_shown = !name.starts_with(b".") || name == b".well-known";
        is_ours &= is_shown && (1..=255).contains(&name.len());
        is_ours &= !name.iter().any(|byte| matches!(byte, 0 | b'/'));
        whole.extend(b"/".iter().take(usize::from(at != 0)));
        whole.extend(name);
    }
    Ok(Some(whole).filter(|whole| is_ours && whole.len() <= 4095))
}

#[test]
fn odd() {
    use dope_test::Dice;
    use sark::files::Named;
    const PARTS: [&str; 14] = [
        "a",
        "css",
        "site.css",
        ".",
        "/",
        "/",
        "%2F",
        "%2e",
        "%00",
        "%4",
        "%zz",
        ".well-known",
        "\0",
        "\u{f6}",
    ];
    let mut dice = Dice(0x9E37_79B9_7F4A_7C15);
    let mut seen = [0; 3];
    for _ in 0..100_000 {
        let mut text = String::new();
        for _ in 0..1 + dice.roll(6) {
            text.push_str(dice.pick(&PARTS));
        }
        let name = name(&text).map(|name| name.path().map(|path| path.as_bytes().to_vec()));
        let want = told(&text);
        seen[want.as_ref().map_or(2, |want| usize::from(want.is_some()))] += 1;
        assert_eq!(name, want, "{text:?}");
    }
    assert!(seen.iter().all(|count| *count > 10_000), "{seen:?}");
}

#[test]
fn media() {
    for (name, media) in [
        ("a.html", "text/html; charset=utf-8"),
        ("dir.d/A.JS", "text/javascript; charset=utf-8"),
        ("a.min.css", "text/css; charset=utf-8"),
        ("a.woff2", "font/woff2"),
        ("a.webp", "image/webp"),
        ("a", "application/octet-stream"),
        ("dir.js/a", "application/octet-stream"),
        ("a.", "application/octet-stream"),
    ] {
        let asset = rc::Rc::new(files::Asset::new(
            name,
            0,
            desk::Desk::form(b""),
            [None, None],
        ));
        let sent = desk::Desk::asset(&asset, &head::Head::NONE);
        let text = str::from_utf8(sent.as_ref()).expect("headers");
        assert!(
            text.contains(&format!("content-type: {media}\r\n")),
            "{name} {text}"
        );
    }
}

#[test]
fn wants() {
    use sark::reply::Value;
    let mut sheet = reply::Sheet::default();
    let body: Vec<u8> = (0..1000).map(|i| i as u8).collect();
    let form = desk::Desk::form(&body);
    form.tag.write(&mut sheet);
    let asset = rc::Rc::new(files::Asset::new("file.txt", CHANGED, form, [None, None]));
    let tag = String::from_utf8_lossy(sheet.text()).into_owned();
    let other = "\"0123456789abcdef\"";
    use std::ops::Range;
    const WHOLE: (&str, Range<usize>) = ("200", 0..1000);
    const FRESH: (&str, Range<usize>) = ("304", 0..0);
    const FAILED: (&str, Range<usize>) = ("412", 0..0);
    const BEYOND: (&str, Range<usize>) = ("416", 0..0);
    for (lines, (code, range)) in [
        (String::new(), WHOLE),
        (format!("If-None-Match: {tag}"), FRESH),
        (format!("If-None-Match: W/{tag}"), FRESH),
        (format!("If-None-Match: {other}, \"a,b\" , {tag}"), FRESH),
        (
            format!("If-None-Match: {other}\r\nif-none-match: {tag}"),
            FRESH,
        ),
        ("If-None-Match: *".into(), FRESH),
        (format!("If-None-Match: {other}"), WHOLE),
        (
            format!("If-None-Match: {other}\r\nIf-Modified-Since: {DATE}"),
            WHOLE,
        ),
        ("If-None-Match: broken".into(), WHOLE),
        (format!("If-Modified-Since: {DATE}"), FRESH),
        (format!("If-Modified-Since: {LATE}"), FRESH),
        (format!("If-Modified-Since: {EARLY}"), WHOLE),
        ("If-Modified-Since: yesterday".into(), WHOLE),
        (format!("If-Match: {tag}"), WHOLE),
        (format!("If-Match: {other}, {tag}"), WHOLE),
        ("If-Match: *".into(), WHOLE),
        (format!("If-Match: W/{tag}"), FAILED),
        (format!("If-Match: {other}"), FAILED),
        (format!("If-Unmodified-Since: {DATE}"), WHOLE),
        (format!("If-Unmodified-Since: {EARLY}"), FAILED),
        (
            format!("If-Match: {tag}\r\nIf-Unmodified-Since: {EARLY}"),
            WHOLE,
        ),
        ("Range: bytes=0-0".into(), ("206", 0..1)),
        ("Range: bytes=10-19".into(), ("206", 10..20)),
        ("Range: Bytes=990-2000".into(), ("206", 990..1000)),
        ("Range: bytes=999-".into(), ("206", 999..1000)),
        ("Range: bytes=-10".into(), ("206", 990..1000)),
        ("Range: bytes=-5000".into(), ("206", 0..1000)),
        ("Range: bytes=-0".into(), BEYOND),
        ("Range: bytes=1000-".into(), BEYOND),
        ("Range: bytes=99999999999999999999-".into(), BEYOND),
        ("Range: bytes=5-4".into(), WHOLE),
        ("Range: bytes=0-1,5-6".into(), WHOLE),
        ("Range: bytes=a-b".into(), WHOLE),
        ("Range: bytes=-".into(), WHOLE),
        ("Range: items=0-1".into(), WHOLE),
        (
            format!("Range: bytes=0-1\r\nIf-Range: {tag}"),
            ("206", 0..2),
        ),
        (
            format!("Range: bytes=0-1\r\nIf-Range: {DATE}"),
            ("206", 0..2),
        ),
        (format!("Range: bytes=0-1\r\nIf-Range: W/{tag}"), WHOLE),
        (format!("Range: bytes=0-1\r\nIf-Range: {other}"), WHOLE),
        (format!("Range: bytes=0-1\r\nIf-Range: {LATE}"), WHOLE),
        (format!("Range: bytes=0-1\r\nIf-None-Match: {tag}"), FRESH),
    ] {
        let text = if lines.is_empty() {
            "\r\n".into()
        } else {
            format!("{lines}\r\n\r\n")
        };
        let mut ask = common::Ask::new(b"", text.as_bytes(), b"");
        ask.head.wants = Some(0);
        let sent = desk::Desk::asset(&asset, &ask.head);
        let mut parts = sent.as_ref().splitn(6, |byte| *byte == b'|');
        assert_eq!(parts.next(), Some(code.as_bytes()), "{lines}");
        let headers = str::from_utf8(parts.nth(3).expect("headers")).expect("text");
        if code == "206" {
            let span = format!(
                "content-range: bytes {}-{}/1000\r\n",
                range.start,
                range.end - 1
            );
            assert!(headers.contains(&span), "{lines} {headers}");
        }
        assert_eq!(parts.next(), Some(&body[range]), "{lines}");
    }
    let mut ask = common::Ask::new(b"", b"Range: bytes=0-1\r\n\r\n", b"");
    ask.head.verb = sark::Verb::Head;
    ask.head.wants = Some(0);
    let sent = desk::Desk::asset(&asset, &ask.head);
    let text = str::from_utf8(sent.as_ref()).expect("head");
    assert!(
        text.starts_with("200||||")
            && text.contains("content-length: 1000\r\n")
            && text.ends_with('|')
    );
}

/// a form that lies on the disk is opened once it is picked, and only for whom it is sent to
#[test]
fn far() {
    use dope::file::{self, path::Relative};
    use dope_test::Dir;
    use sark::{
        files::{Body, Far, Form},
        reply::{More, Then, Value},
    };
    use std::fs;
    let dir = Dir::new(env!("CARGO_TARGET_TMPDIR"), "far");
    let open = |name: &str| file::File::from(fs::File::open(dir.join(name)).expect("open"));
    let write = |text: &[u8]| fs::write(dir.join("a.js"), text).expect("write");
    write(&[b'a'; 5000]);
    let facts = open("a.js").facts().expect("facts");
    let root = rc::Rc::new(open("."));
    let name = Relative::parse(b"a.js").expect("a name");
    let body = Body::Far(Far::new(root, name.into(), facts.size));
    let tag = (&facts).into();
    let form = Form { tag, body };
    let packed = [None, Some(desk::Desk::form(b"br"))];
    let asset = rc::Rc::new(files::Asset::new(
        "a.js",
        facts.changed.to_secs().get(),
        form,
        packed,
    ));
    let ask = |lines: &str, verb, accept: &str| {
        let text = format!("{lines}\r\n");
        let mut ask = common::Ask::new(b"", text.as_bytes(), b"");
        ask.head.wants = (!lines.is_empty()).then_some(0);
        ask.head.verb = verb;
        ask.head.accept = ask.head.accept.with(accept.as_bytes());
        asset.clone().send(desk::Desk::on(&ask.head))
    };
    let text = |sent| {
        let more = More::from(sent);
        String::from_utf8(more.text.expect("text").as_ref().to_vec()).expect("letters")
    };
    let mut sheet = reply::Sheet::default();
    Value::write(&tag, &mut sheet);
    let same = format!(
        "If-None-Match: {}\r\n",
        String::from_utf8_lossy(sheet.text())
    );
    for (lines, verb, accept, front, end) in [
        ("", sark::Verb::Get, "br", "200|", "|br"),
        ("", sark::Verb::Head, "", "200|", "|"),
        (&same, sark::Verb::Get, "", "304|", "|"),
        ("Range: bytes=5000-\r\n", sark::Verb::Get, "", "416|", "|"),
    ] {
        let said = text(ask(lines, verb, accept));
        assert!(said.starts_with(front) && said.ends_with(end), "{said}");
        assert_eq!(
            said.contains("content-length: 5000\r\n"),
            verb == sark::Verb::Head
        );
    }
    let part = "Range: bytes=7-9\r\n";
    for (lines, status, range) in [("", "200|", 0..5000), (part, "206|", 7..10)] {
        let later = ask(lines, sark::Verb::Get, "").later().ok().expect("later");
        assert_eq!(later.far().expect("far").path.lend().as_bytes(), b"a.js");
        let held = later.open(open("a.js").into()).expect("open");
        // while one is on its way the next takes the same file
        let more = More::from(ask(lines, sark::Verb::Get, ""));
        let front = more.text.expect("head");
        assert!(front.as_ref().starts_with(status.as_bytes()));
        assert!(matches!(more.then, Some(Then::File(rest)) if rest.range == range));
        drop(held);
    }
    let later = ask("", sark::Verb::Get, "")
        .later()
        .ok()
        .expect("closed again");
    write(b"another one");
    let later = later.open(open("a.js").into()).expect("open");
    let out = desk::Desk::on(&head::Head::NONE);
    let more = More::from(reply::Response::send(later, out));
    let said = more.text.expect("head");
    let said = str::from_utf8(said.as_ref()).expect("letters");
    assert!(said.contains("content-length: 11\r\n") && said.contains("vary: accept-encoding\r\n"));
    assert!(!said.contains(same.trim_end().trim_start_matches("If-None-Match: ")));
    assert!(matches!(more.then, Some(Then::File(rest)) if rest.range == (0..11)));
}

#[test]
fn forms() {
    let form = |text: &str| desk::Desk::form(text.as_bytes());
    let one = rc::Rc::new(files::Asset::new("a.css", 0, form("plain"), [None, None]));
    let packed = [Some(form("gzip")), Some(form("br"))];
    let all = rc::Rc::new(files::Asset::new("a.css", 0, form("plain"), packed));
    for (accept, want) in [
        ("br;q=1, gzip;q=0.8", "br"),
        ("gzip, br", "br"),
        ("gzip", "gzip"),
        ("gzip;q=0.5, identity", "plain"),
        ("deflate", "plain"),
    ] {
        let mut req = head::Head::NONE;
        req.accept = req.accept.with(accept.as_bytes());
        for (file, varies, body) in [(&all, true, want), (&one, false, "plain")] {
            let sent = desk::Desk::asset(file, &req);
            let text = str::from_utf8(sent.as_ref()).expect("response");
            assert!(
                text.starts_with("200||||") && text.ends_with(&format!("|{body}")),
                "{text}"
            );
            assert!(text.contains(&format!("content-length: {}\r\n", body.len())));
            assert_eq!(text.contains("vary: accept-encoding\r\n"), varies);
            let code = text
                .lines()
                .find_map(|line| line.strip_prefix("content-encoding: "));
            assert_eq!(code, (body != "plain").then_some(body));
        }
    }
    let mut req = head::Head::NONE;
    req.accept = req.accept.with(b"identity;q=0");
    assert!(desk::Desk::asset(&one, &req).as_ref().starts_with(b"406|"));
}
