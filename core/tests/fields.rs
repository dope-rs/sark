pub mod common;
use sark::{head, request};
use std::borrow;

#[derive(sark::Query, Debug, PartialEq)]
#[query(default = 0)]
struct Sum {
    a: i32,
    b: i32,
}

#[test]
fn query() {
    for query in ["a=1&a=2", "%61=1", "c=x&a=1&a=x"] {
        assert_eq!(
            common::Ask::new(query.as_bytes(), b"", b"").pick::<Sum, _>(),
            Ok(Sum { a: 1, b: 0 })
        );
    }
    assert_eq!(
        common::Ask::new(b"a=-1&b=1", b"", b"").pick::<Sum, _>(),
        Ok(Sum { a: -1, b: 1 })
    );
    for (query, cause) in [
        ("a=", request::Invalid::Missing),
        ("a=+1", request::Invalid::Type),
        ("a=%2", request::Invalid::Escape),
        ("a=2147483648&a=1", request::Invalid::Type),
    ] {
        let req = common::Ask::new(query.as_bytes(), b"", b"");
        let wrong = request::Wrong { name: "a", cause };
        assert_eq!(req.pick::<Sum, _>(), Err(sark::Refusal::Wrong(wrong)));
        assert_eq!(req.pick::<Result<Sum, request::Wrong>, _>(), Ok(Err(wrong)));
    }
}

#[derive(sark::Query, Debug, PartialEq)]
struct Odd {
    #[query(name = "a b")]
    blank: Option<u8>,
    #[query(name = "a+b")]
    plus: Option<u8>,
    #[query(name = "%61")]
    coded: Option<u8>,
}

#[test]
fn names() {
    for lead in ["", "x=1&"] {
        for (query, want) in [
            ("a+b=1", [Some(1), None, None]),
            ("a%20b=1", [Some(1), None, None]),
            ("a b=1", [Some(1), None, None]),
            ("a%2Bb=2", [None, Some(2), None]),
            ("%61=3", [None, None, None]),
            ("%2561=3", [None, None, Some(3)]),
        ] {
            let query = format!("{lead}{query}");
            let odd = common::Ask::new(query.as_bytes(), b"", b"")
                .pick::<Odd, _>()
                .expect("odd");
            assert_eq!([odd.blank, odd.plus, odd.coded], want, "{query}");
        }
    }
}

#[derive(sark::Query, Debug, PartialEq)]
struct Walk {
    a: Option<i8>,
    b: u16,
    #[query(name = "3", default = String::new())]
    text: String,
}

fn plain(query: &[u8]) -> Result<Walk, request::Wrong> {
    Ok(Walk {
        a: value(query, "a")?,
        b: need(value(query, "b")?, "b")?,
        text: word(query, "3")?.unwrap_or_default(),
    })
}

#[test]
fn same() {
    const PARTS: [&str; 19] = [
        "a", "b", "3", "=", "&", "1", "2", "-", "+", "%", "%61", "%62", "%33", "x", "a=", "&b=",
        "\u{e9}", "128", "65536",
    ];
    let check = |query: &str| {
        let req = common::Ask::new(query.as_bytes(), b"", b"");
        let read = req
            .pick::<Result<Walk, request::Wrong>, _>()
            .expect("argument");
        assert_eq!(read, plain(query.as_bytes()), "{query}");
    };
    for number in 0..PARTS.len().pow(4) {
        let mut query = String::new();
        let mut rest = number;
        while rest != 0 {
            query.push_str(PARTS[rest % PARTS.len()]);
            rest /= PARTS.len();
        }
        check(&query);
        check(&format!("a=1&b=2{query}"));
        check(&format!("b=12345{query}&3=y"));
    }
}

#[test]
fn defaults() {
    #[derive(sark::Query, Debug, PartialEq)]
    #[query(default)]
    struct Page {
        skip: usize,
        #[query(name = "n", default = 2, clamp = 1..=3)]
        take: u8,
    }
    for (query, take) in [("", 2), ("n=1", 1), ("n=3", 3)] {
        assert_eq!(
            common::Ask::new(query.as_bytes(), b"", b"").pick::<Page, _>(),
            Ok(Page { skip: 0, take })
        );
    }
    for query in ["n=0", "n=4"] {
        assert_eq!(
            common::Ask::new(query.as_bytes(), b"", b"").pick::<Page, _>(),
            Err(sark::Refusal::Wrong(request::Wrong {
                name: "n",
                cause: request::Invalid::Range
            }))
        );
    }
}

#[test]
fn form() {
    use sark::request::{Argument as _, Media};
    #[derive(sark::Form, Debug, PartialEq)]
    struct Data<'a> {
        name: &'a [u8],
        #[form(default)]
        value: i32,
        more: Option<u8>,
    }
    assert_eq!(Data::BODY, Some(Media::Form));
    let req = common::Ask::new(b"name=x", b"", b"name=y");
    assert_eq!(
        req.pick::<Data, _>(),
        Ok(Data {
            name: b"y",
            value: 0,
            more: None
        })
    );
    assert_eq!(
        common::Ask::new(b"name=x", b"", b"").pick::<Data, _>(),
        Err(sark::Refusal::Wrong(request::Wrong {
            name: "name",
            cause: request::Invalid::Missing
        }))
    );
}

#[test]
fn cookie() {
    use sark::http::Ticket;
    #[derive(sark::Cookie)]
    #[cookie("sid")]
    struct Sid(Ticket);
    let digits = "ab".repeat(32);
    let lines = format!("Cookie: a=b\r\nCookie: sid={digits}; sid=x\r\n\r\n");
    assert_eq!(Sid::NAME.as_str(), "sid");
    assert_eq!(
        common::Ask::new(b"", lines.as_bytes(), b"")
            .pick::<Sid, _>()
            .expect("sid")
            .0
            .as_ref(),
        digits.as_bytes()
    );
    for (lines, cause) in [
        ("", request::Invalid::Auth),
        ("Cookie: sid=x\r\n\r\n", request::Invalid::Type),
    ] {
        use sark::Status;
        let wrong = request::Wrong { name: "sid", cause };
        let refusal = common::Ask::new(b"", lines.as_bytes(), b"")
            .pick::<Sid, _>()
            .err();
        assert_eq!(refusal, Some(sark::Refusal::Wrong(wrong)));
        let status = if lines.is_empty() {
            Status::UNAUTHORIZED
        } else {
            Status::UNPROCESSABLE_CONTENT
        };
        assert_eq!(refusal.map(sark::Refusal::status), Some(status));
    }
    #[derive(Debug, PartialEq, sark::Cookie)]
    #[cookie("a")]
    struct Raw<'a>(Option<&'a [u8]>);
    for (text, value) in [
        ("a=1", Some("1")),
        ("a = \"x\" ", Some("\"x\"")),
        ("a==", Some("=")),
        ("a=", Some("")),
        ("a", None),
        ("a x=1", None),
        ("ab=1", None),
        ("A=1", None),
        ("b=1", None),
        ("", None),
    ] {
        let line = format!("Cookie: {text}\r\n\r\n");
        let ask = common::Ask::new(b"", line.as_bytes(), b"");
        assert_eq!(
            ask.pick::<Raw<'_>, _>(),
            Ok(Raw(value.map(str::as_bytes))),
            "{text:?}"
        );
    }
}

#[test]
fn headers() {
    use sark::reply::{Headers, Lines, Sheet, Wire};
    use std::num::NonZeroU16;
    #[derive(sark::Headers, Debug, PartialEq)]
    struct Seen {
        #[header("X-Cache")]
        state: u8,
        #[header("X-Id")]
        id: Option<u8>,
    }
    for (lines, want) in [
        (
            "X-Id:1\r\nx-cache:\t2 \r\n\r\n",
            Ok(Seen {
                state: 2,
                id: Some(1),
            }),
        ),
        (
            "x-cache:1\r\nX-Cache:2\r\n\r\n",
            Err(("x-cache", request::Invalid::Twice)),
        ),
        (
            "x-cache:1\r\nX-id:256\r\n\r\n",
            Err(("x-id", request::Invalid::Type)),
        ),
        (
            "x-id:x\r\n\r\n",
            Err(("x-cache", request::Invalid::Missing)),
        ),
    ] {
        let want =
            want.map_err(|(name, cause)| sark::Refusal::Wrong(request::Wrong { name, cause }));
        assert_eq!(
            common::Ask::new(b"", lines.as_bytes(), b"").pick::<Seen, _>(),
            want
        );
    }
    let seen = common::Ask::new(b"", b"x-CACHE: 7\r\n\r\n", b"")
        .pick::<Seen, _>()
        .expect("state");
    assert_eq!(seen, Seen { state: 7, id: None });
    for (wire, bytes) in [
        (Wire::One, b"x-cache: 7\r\n".as_slice()),
        (Wire::Two, b"\x00\x07x-cache\x017"),
        (Wire::Three, b"\x27\x00x-cache\x017"),
    ] {
        let mut out = Sheet::default();
        seen.write(&mut Lines::new(wire, &mut out));
        assert_eq!(out.text(), bytes);
    }
    #[derive(sark::Headers, Debug, PartialEq)]
    struct Lent<'a> {
        bytes: &'a [u8],
        none: Option<&'a [u8]>,
        text: borrow::Cow<'a, str>,
    }
    let ask = common::Ask::new(b"", b"text: a\r\nBytes: \xff\r\n\r\n", b"");
    let lent = ask.pick::<Lent<'_>, _>();
    let want = Lent {
        bytes: b"\xff",
        none: None,
        text: "a".into(),
    };
    assert_eq!(lent, Ok(want));
    #[derive(sark::Headers)]
    struct Only {
        #[header("X-Out")]
        out: &'static str,
        #[header("Location")]
        to: String,
        #[header("X-Count")]
        count: NonZeroU16,
    }
    let mut out = Sheet::default();
    Only {
        out: "yes",
        to: "/a\r\nset-cookie: b\0c".into(),
        count: NonZeroU16::MAX,
    }
    .write(&mut Lines::new(Wire::One, &mut out));
    assert_eq!(
        out.text(),
        b"x-out: yes\r\nlocation: /a  set-cookie: b c\r\nx-count: 65535\r\n"
    );
}

#[derive(sark::Form, Debug, PartialEq)]
struct Data<'a> {
    name: borrow::Cow<'a, str>,
    age: u32,
    city: borrow::Cow<'a, str>,
    kind: Kind,
    active: bool,
}

#[derive(Debug, PartialEq)]
struct Kind(char);

impl std::str::FromStr for Kind {
    type Err = ();

    fn from_str(text: &str) -> Result<Self, ()> {
        let mut letters = text.chars();
        match (letters.next(), letters.next()) {
            (Some(letter), None) => Ok(Self(letter)),
            _ => Err(()),
        }
    }
}

#[derive(sark::Query, Debug, PartialEq)]
struct Query<'a> {
    a: Option<i64>,
    #[query(default = 2, clamp = 1..=999)]
    b: u16,
    #[query(name = "x+y")]
    raw: Option<&'a [u8]>,
    tag: Option<borrow::Cow<'a, str>>,
}

#[derive(sark::Query, Debug, PartialEq)]
struct List<'a> {
    page: Option<u8>,
    #[query(default = 20, clamp = 1..=100)]
    size: i16,
    word: borrow::Cow<'a, str>,
    #[query(default)]
    is: bool,
    id: u64,
}

#[derive(sark::Cookie)]
#[cookie("sid")]
struct Sid<'a>(borrow::Cow<'a, str>);

#[derive(sark::Cookie)]
#[cookie("n")]
struct Count(Option<i32>);

fn decode(bytes: &[u8], form: bool) -> Result<String, request::Invalid> {
    let mut out = Vec::new();
    let mut rest = bytes.iter().copied();
    while let Some(byte) = rest.next() {
        out.push(match byte {
            b'+' if form => b' ',
            b'%' => {
                let mut hex = || rest.next().and_then(|b| char::from(b).to_digit(16));
                let (Some(a), Some(b)) = (hex(), hex()) else {
                    return Err(request::Invalid::Escape);
                };
                (a * 16 + b) as u8
            }
            _ => byte,
        });
    }
    String::from_utf8(out).map_err(|_bad| request::Invalid::Utf8)
}

fn find<'a>(input: &'a [u8], key: &str) -> Option<&'a [u8]> {
    for pair in input.split(|b| *b == b'&') {
        let mut parts = pair.splitn(2, |b| *b == b'=');
        if decode(parts.next()?, true).as_deref() == Ok(key) {
            return Some(parts.next().unwrap_or_default());
        }
    }
    None
}

fn parse<T: std::str::FromStr>(text: &str) -> Result<T, request::Invalid> {
    text.parse().map_err(|_bad| match text {
        "" => request::Invalid::Missing,
        _ => request::Invalid::Type,
    })
}

fn word(bytes: &[u8], name: &'static str) -> Result<Option<String>, request::Wrong> {
    find(bytes, name)
        .map(|raw| decode(raw, true))
        .transpose()
        .map_err(|cause| request::Wrong { name, cause })
}

fn value<T: std::str::FromStr>(
    bytes: &[u8],
    name: &'static str,
) -> Result<Option<T>, request::Wrong> {
    word(bytes, name)?
        .as_deref()
        .map(parse)
        .transpose()
        .map_err(|cause| request::Wrong { name, cause })
}

fn need<T>(item: Option<T>, name: &'static str) -> Result<T, request::Wrong> {
    item.ok_or(request::Wrong {
        name,
        cause: request::Invalid::Missing,
    })
}

fn data(bytes: &[u8]) -> Result<Data<'_>, request::Wrong> {
    Ok(Data {
        name: need(word(bytes, "name")?, "name")?.into(),
        age: need(value(bytes, "age")?, "age")?,
        city: need(word(bytes, "city")?, "city")?.into(),
        kind: need(value(bytes, "kind")?, "kind")?,
        active: need(value(bytes, "active")?, "active")?,
    })
}

fn ask(bytes: &[u8]) -> Result<Query<'_>, request::Wrong> {
    let a = value(bytes, "a")?;
    let b = value(bytes, "b")?.unwrap_or(2);
    if !(1..=999).contains(&b) {
        return Err(request::Wrong {
            name: "b",
            cause: request::Invalid::Range,
        });
    }
    Ok(Query {
        a,
        b,
        raw: find(bytes, "x+y"),
        tag: word(bytes, "tag")?.map(Into::into),
    })
}

fn list(bytes: &[u8]) -> Result<List<'_>, request::Wrong> {
    let page = value(bytes, "page")?;
    let size = value(bytes, "size")?.unwrap_or(20);
    if !(1..=100).contains(&size) {
        return Err(request::Wrong {
            name: "size",
            cause: request::Invalid::Range,
        });
    }
    Ok(List {
        page,
        size,
        word: need(word(bytes, "word")?, "word")?.into(),
        is: value(bytes, "is")?.unwrap_or(false),
        id: need(value(bytes, "id")?, "id")?,
    })
}

fn crumb<'a>(bytes: &'a [u8], key: &[u8]) -> Option<&'a [u8]> {
    bytes.split(|b| *b == b';').find_map(|pair| {
        let mut parts = pair.splitn(2, |b| *b == b'=');
        if parts.next()?.trim_ascii() == key {
            Some(parts.next()?.trim_ascii())
        } else {
            None
        }
    })
}

fn made<'a, T: request::Pairs<'a>>(slots: T::Slots) -> Result<T, request::Wrong> {
    T::take(slots)
}

fn check(bytes: &[u8]) {
    use sark::{
        head::Fields,
        request::{Argument, By, Code, Digits as _, Formed},
    };
    let got = Data::read(bytes, "body");
    assert_eq!(got, data(bytes), "{bytes:?}");
    if let Ok(form) = got {
        for (key, text) in [("name", form.name), ("city", form.city)] {
            let raw = find(bytes, key).expect("present");
            if !raw.contains(&b'%') && !raw.contains(&b'+') {
                assert!(matches!(text, borrow::Cow::Borrowed(_)));
                if !raw.is_empty() {
                    assert_eq!(text.as_ptr(), raw.as_ptr());
                }
            }
        }
    }
    let slots = request::Entries::new(bytes).fill::<Query<'_>>();
    assert_eq!(made::<Query<'_>>(slots), ask(bytes), "{bytes:?}");
    let slots = request::Entries::new(bytes).fill::<List<'_>>();
    assert_eq!(made::<List<'_>>(slots), list(bytes), "{bytes:?}");
    let mut slots = Default::default();
    <(Sid<'_>, Count)>::crumbs(&mut slots, bytes);
    let input = common::Ask::new(bytes, b"", bytes);
    let req = input.request();
    use std::str::from_utf8;
    let utf = |s| from_utf8(s).map_err(|_bad| request::Invalid::Utf8);
    let sid = crumb(bytes, b"sid")
        .ok_or(request::Invalid::Missing)
        .and_then(utf);
    let n = crumb(bytes, b"n")
        .map(|s| utf(s).and_then(parse))
        .transpose();
    let bad = |name| move |cause| sark::Refusal::Wrong(request::Wrong { name, cause });
    let found = Sid::take(&req, slots.0).map(|sid| sid.0);
    assert_eq!(
        found.as_deref(),
        sid.map_err(bad("sid")).as_deref(),
        "{bytes:?}"
    );
    assert_eq!(
        Count::take(&req, slots.1).map(|n| n.0),
        n.map_err(bad("n")),
        "{bytes:?}"
    );
    let raw = find(bytes, "a").unwrap_or(bytes);
    let path = By::<usize>::NEW.parse(request::Text::new(raw, Code::Path));
    assert_eq!(path, decode(raw, false).and_then(|s| parse(&s)), "{raw:?}");
}

#[test]
fn pairs() {
    #[derive(sark::Cookie)]
    #[cookie("sid")]
    struct Raw<'a>(&'a [u8]);
    let input = b"a=1&a=2";
    let (one, two) = request::Entries::new(input).fill::<(Query<'_>, Query<'_>)>();
    assert_eq!(made::<Query<'_>>(one), made::<Query<'_>>(two));
    let pieces: &[&[u8]] = &[
        b"a=",
        b"&b=",
        b"a=-",
        b"%61=42",
        b"&tag=",
        b"&x%2by=",
        b"&",
        b"=",
        b"+",
        b"name=",
        b"&age=",
        b"&city=",
        b"&kind=",
        b"&kind=y",
        b"&active=true",
        b"false",
        b"%",
        b"%2",
        b"%2b",
        b"%26",
        b"%FF",
        b"%C3%A9",
        b"\xc3\xa9",
        b"\x80",
        b"%gg",
        b"09",
        b"000000000000000000000",
        b"18446744073709551616",
        b"-9223372036854775808",
        b"4294967296",
        b"0",
        b"999",
        b"sid=",
        b"sid = ",
        b"; sid=x",
        b"\t;\tn=",
        b"n=-1",
        b" ; ",
        b"\t",
        b";",
        b"SID=x",
        b"0123456789012345678901234567890123456789012345678901234567890123",
    ];
    let values: [(&[u8], &[&[u8]]); 6] = [
        (b"page", &[b"7", b"42", b"255", b"256", b"-1", b"007", b""]),
        (b"size", &[b"1", b"100", b"101", b"0", b"-20", b"99", b"+5"]),
        (
            b"word",
            &[b"", b"a", b"one+two", b"%61", b"0123456789abcdef", b"%zz"],
        ),
        (b"is", &[b"true", b"false", b"True", b"truer", b"fals", b""]),
        (
            b"id",
            &[
                b"18446744073709551615",
                b"9223372036854775807",
                b"9223372036854775808",
                b"12345678",
                b"1234567",
                b"123456789",
                b"0",
                b"-0",
                b"1x",
            ],
        ),
        (b"other", &[b"1", b"&", b"=="]),
    ];
    use dope_test::Dice;
    let mut dice = Dice(0x914b_9739_e21a_4dc5);
    let crumbs = [
        "sid",
        "sid=",
        "sid=1",
        "sid = 2 ",
        "sid=a=b",
        "SID=3",
        "sidx=4",
        "a=sid=5",
        "a",
        "=",
        ";",
        "; ",
        ";;",
        " ; ",
        "",
        "theme=dark",
        "_ga=GA1.2.1234567890.1734890000",
        "x=\u{e9}",
        "sid=\u{e9};",
        "0123456789012345",
        "sid\t=6",
        "sid=\t7\t",
    ];
    let mut line = String::new();
    let mut random = Dice(0x2545_f491_4f6c_dd1d);
    for _ in 0..300_000 {
        line.clear();
        for _ in 0..random.roll(7) {
            line.push_str(random.pick(&crumbs));
            line.push_str(random.pick(&["; ", ";", ""]));
        }
        let lines = format!("Cookie: {line}\r\n\r\n");
        let input = common::Ask::new(b"", lines.as_bytes(), b"");
        let sid = input.pick::<Raw, _>();
        assert_eq!(
            sid.ok().map(|sid| sid.0),
            crumb(line.as_bytes(), b"sid"),
            "{line:?}"
        );
    }
    let mut bytes = Vec::new();
    for i in 0..264_000 {
        bytes.clear();
        match i % 6 {
            0 => bytes.extend(b"name=alice&age=42&city=Seoul&kind=x&active=true"),
            1 => bytes.extend(b"a=-123456789&b=42&x%2By=%&tag=one+two"),
            2 => bytes.extend(b"n=-7; other=123; sid=1234567890; sid=last"),
            3 => {
                bytes.extend(b"a=");
                for _ in 0..dice.roll(22) {
                    bytes.push(b'0' + dice.roll(10) as u8);
                }
            }
            4 => {
                let first = dice.roll(3) / 2 * dice.roll(values.len());
                for at in 0..values.len() {
                    let (name, all) = values[(first + at) % values.len()];
                    if dice.roll(6) == 0 {
                        continue;
                    }
                    if !bytes.is_empty() {
                        bytes.push(b'&');
                    }
                    let value: &[u8] = dice.pick(all);
                    bytes.extend([name, b"=", value].concat());
                }
                if dice.roll(2) == 0 {
                    check(&bytes);
                    continue;
                }
            }
            _ => {}
        }
        for _ in 0..dice.roll(10) {
            let piece: &[u8] = dice.pick(pieces);
            let at = if dice.roll(2) == 0 {
                bytes.len()
            } else {
                dice.roll(bytes.len() + 1)
            };
            bytes.splice(at..at, piece.iter().copied());
        }
        if dice.roll(3) == 0 {
            bytes.truncate(dice.roll(bytes.len() + 1));
        }
        for _ in 0..dice.roll(4) {
            bytes.insert(dice.roll(bytes.len() + 1), dice.roll(256) as u8);
        }
        check(&bytes);
    }
}

/// written by hand: it says its name, and what it does with a value
struct Word;

impl<'a> head::Fields<'a> for Word {
    const QUERY: head::List = head::List::of(&["word"]);

    type Slots = Option<request::Text<'a>>;
    type Held = head::Reads;

    fn answer<S: request::Source<'a>>(slots: &mut Self::Slots, _: usize, source: &mut S) {
        *slots = source.value();
    }
}

#[test]
fn hand() {
    let entries = request::Entries::new(b"x=1&word=hello");
    let word = entries.fill::<Word>().map(|word| word.raw());
    assert_eq!(word, Some(&b"hello"[..]));
}
