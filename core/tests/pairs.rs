use sark::{head, request};
use std::borrow;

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
struct Ask<'a> {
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

fn data(bytes: &[u8]) -> Result<Data<'_>, request::Wrong> {
    let field = |name| {
        let value = find(bytes, name).ok_or(request::Invalid::Missing);
        value.and_then(|raw| decode(raw, true))
    };
    let bad = |name| move |cause| request::Wrong { name, cause };
    Ok(Data {
        name: field("name").map_err(bad("name"))?.into(),
        age: field("age").and_then(|s| parse(&s)).map_err(bad("age"))?,
        city: field("city").map_err(bad("city"))?.into(),
        kind: field("kind").and_then(|s| parse(&s)).map_err(bad("kind"))?,
        active: field("active")
            .and_then(|s| parse(&s))
            .map_err(bad("active"))?,
    })
}

fn ask(bytes: &[u8]) -> Result<Ask<'_>, request::Wrong> {
    let bad = |name| move |cause| request::Wrong { name, cause };
    let field = |name| find(bytes, name).map(|raw| decode(raw, true));
    let a = field("a")
        .map(|s| parse(&s?))
        .transpose()
        .map_err(bad("a"))?;
    let b = match field("b") {
        None => 2,
        Some(s) => s.and_then(|s| parse(&s)).map_err(bad("b"))?,
    };
    if !(1..=999).contains(&b) {
        return Err(bad("b")(request::Invalid::Range));
    }
    Ok(Ask {
        a,
        b,
        raw: find(bytes, "x+y"),
        tag: field("tag")
            .transpose()
            .map_err(bad("tag"))?
            .map(Into::into),
    })
}

fn list(bytes: &[u8]) -> Result<List<'_>, request::Wrong> {
    let bad = |name| move |cause| request::Wrong { name, cause };
    let field = |name| find(bytes, name).map(|raw| decode(raw, true));
    let page = field("page").map(|s| parse(&s?)).transpose();
    let size = field("size").map_or(Ok(20), |s| parse(&s?));
    let size = size.and_then(|size| match size {
        1..=100 => Ok(size),
        _ => Err(request::Invalid::Range),
    });
    let need = |text: Option<Result<String, _>>| text.unwrap_or(Err(request::Invalid::Missing));
    Ok(List {
        page: page.map_err(bad("page"))?,
        size: size.map_err(bad("size"))?,
        word: need(field("word")).map_err(bad("word"))?.into(),
        is: field("is")
            .map_or(Ok(false), |s| parse(&s?))
            .map_err(bad("is"))?,
        id: need(field("id"))
            .and_then(|s| parse(&s))
            .map_err(bad("id"))?,
    })
}

fn cookie<'a>(bytes: &'a [u8], key: &[u8]) -> Option<&'a [u8]> {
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
        Verb,
        head::{Fields, Head},
        request::{Argument, Body, By, Code, Digits as _, Formed, Request, Target},
    };
    use std::str::from_utf8;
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
    let slots = request::Entries::new(bytes).fill::<Ask<'_>>();
    assert_eq!(made::<Ask<'_>>(slots), ask(bytes), "{bytes:?}");
    let slots = request::Entries::new(bytes).fill::<List<'_>>();
    assert_eq!(made::<List<'_>>(slots), list(bytes), "{bytes:?}");
    let mut slots = Default::default();
    <(Sid<'_>, Count)>::crumbs(&mut slots, bytes);
    let target = Target {
        path: b"/",
        query: bytes,
    };
    let head = Head::new(b"", Verb::Get, target);
    let req = Request::new(&head, Body::new(bytes), &None);
    let utf = |s| from_utf8(s).map_err(|_bad| request::Invalid::Utf8);
    let sid = cookie(bytes, b"sid")
        .ok_or(request::Invalid::Missing)
        .and_then(utf);
    let n = cookie(bytes, b"n")
        .map(|s| utf(s).and_then(parse))
        .transpose();
    let bad = |name| {
        move |cause| {
            use sark::Refusal;
            Refusal::Wrong(request::Wrong { name, cause })
        }
    };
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
    let input = b"a=1&a=2";
    let (one, two) = request::Entries::new(input).fill::<(Ask<'_>, Ask<'_>)>();
    assert_eq!(made::<Ask<'_>>(one), made::<Ask<'_>>(two));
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
