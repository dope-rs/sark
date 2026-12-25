pub mod common;

use crate::common::desk;
use dope::queue;
use o3::data::bytes::write;
use sark::{json, reply};
use std::{error, fmt};

const READ: sark::Allow = sark::Allow::only(sark::Verb::Get).with(sark::Verb::Head);

fn check<M>(answer: impl reply::Response<M>, head: &str, body: &[u8]) {
    let text = desk::Desk::new(4096).send(desk::Desk::takes(b"gzip"), answer);
    assert_eq!(
        String::from_utf8_lossy(&text),
        String::from_utf8_lossy(&[head.as_bytes(), body].concat())
    );
}

#[test]
fn responses() {
    use sark::{Refusal, request::Body};
    use std::{borrow::Cow, num::NonZeroU8};
    let plain = "200|text/plain; charset=utf-8|identity|1||";
    let short = "200|text/plain; charset=utf-8||1||";
    let bytes = "200|application/octet-stream||1||";
    check((), "204|||||", b"");
    check(sark::Status::NOT_FOUND, "404|||0||", b"");
    check("a", plain, b"a");
    check(String::from("b"), short, b"b");
    check(Cow::Borrowed("c"), plain, b"c");
    check(Cow::Owned("c".into()), short, b"c");
    check(
        sark::Text((7u8, -8i8)),
        "200|text/plain; charset=utf-8||3||",
        b"7-8",
    );
    check(sark::Text(NonZeroU8::MIN), short, b"1");
    check(sark::Text("d"), plain, b"d");
    check(b"e".as_slice(), bytes, b"e");
    check(vec![b'f'], bytes, b"f");
    check(Body::new(b"g"), bytes, b"g");
    check(true, "200|application/json|identity|4||", b"true");
    let header = "201|text/plain; charset=utf-8|identity|1|allow: GET, HEAD\r\n|";
    check((sark::Status::CREATED, (READ, "a")), header, b"a");
    check((sark::Status::CREATED, READ, "a"), header, b"a");
    check(Refusal::Method(READ), "405|||0|allow: GET, HEAD\r\n|", b"");
    check(Ok::<_, sark::Error>("x"), plain, b"x");
    check(Some((READ, "a")), &header.replace("201", "200"), b"a");
    check(
        Ok::<_, sark::Error>(None::<(sark::Allow, &str)>),
        "404|||0||",
        b"",
    );
    check((sark::Status::ACCEPTED, ()), "202|||0||", b"");
    check(Err::<(), _>(sark::Status::FORBIDDEN), "403|||0||", b"");
    check(
        sark::Error::literal(sark::Status::UNAUTHORIZED, "x"),
        "401|text/plain; charset=utf-8|identity|1||",
        b"x",
    );
}

#[test]
fn head() {
    let mut site = desk::Desk::new(4096);
    let offer = reply::Offer {
        is_silent: true,
        ..reply::Offer::default()
    };
    for size in [100_000, 1_000_000] {
        let body = "x".repeat(size);
        let front = format!("200|text/plain; charset=utf-8||{size}|");
        assert_eq!(
            site.send(offer, body.as_str()),
            format!("{front}|").as_bytes()
        );
        assert_eq!(
            site.send(offer, (READ, body.as_str())),
            format!("{front}allow: GET, HEAD\r\n|").as_bytes()
        );
    }
}

struct Loaded(&'static str);
impl reply::Response for Loaded {
    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        use sark::reply::PLAIN;
        out.load(&PLAIN, reply::Load::Fixed(self.0.as_bytes()))
    }
}

#[test]
fn bare() {
    let long = "x".repeat(9000);
    for (status, head) in [
        (sark::Status::NO_CONTENT, "204|||||"),
        (sark::Status::NOT_MODIFIED, "304|||||"),
        (sark::Status::RESET_CONTENT, "205|||0||"),
    ] {
        check((status, "text"), head, b"");
        check((status, long.clone()), head, b"");
        check((status, long.as_str()), head, b"");
        check((status, Loaded("text")), head, b"");
        check((status, 7u32), head, b"");
        check((status, vec!["text"; 400]), head, b"");
        check((status, sark::Text(7u8)), head, b"");
        check(
            Err::<(), _>(sark::Error::literal(status, "text")),
            head,
            b"",
        );
    }
}

/// what only says that an answer follows is no status
#[test]
fn status() {
    for (code, ends) in [
        (99, false),
        (100, false),
        (199, false),
        (200, true),
        (599, true),
    ] {
        assert_eq!(sark::Status::from_u16(code).is_ok(), ends, "{code}");
    }
    assert!(sark::Status::from_u16(600).is_err());
}

#[derive(Clone, Copy)]
struct Pieces(usize);

impl reply::Plan for Pieces {
    const WIRE: reply::Wire = reply::Wire::Two;
    const LONG: usize = 300;

    fn front(&self, _: reply::Lead) -> impl write::Phrase + use<> {
        "head|"
    }

    fn gap(&self, place: reply::Place, _: u64) -> impl write::Phrase + use<> {
        (place == reply::Place::Near).then_some("near|")
    }

    fn seal(&self, _: &mut reply::Sheet<'_>, _: reply::Lead, _: reply::Seal) {}

    fn trail(&self, sheet: &mut reply::Sheet<'_>, trailers: &impl reply::Headers) {
        sheet.run("|near|");
        trailers.write(&mut reply::Lines::new(reply::Wire::One, sheet));
    }

    fn after(&self, sheet: &mut reply::Sheet<'_>, trailers: &impl reply::Headers) {
        trailers.write(&mut reply::Lines::new(reply::Wire::One, sheet));
    }

    fn most(&self) -> Option<usize> {
        Some(self.0)
    }
}

struct End(usize);

impl reply::Headers for End {
    fn write(&self, lines: &mut reply::Lines<'_, '_>) {
        let line: &'static reply::Field =
            const { &reply::Field::new(sark::head::Name::answer("x-end")) };
        lines.field(line, &"e".repeat(self.0));
    }
}

fn pieces(
    most: usize,
    size: usize,
    request: sark::head::Head<'_>,
    send: impl for<'x> FnOnce(reply::Out<'x, reply::Way<'x, Pieces, reply::Sheet<'x>>>) -> reply::Sent,
) -> (Vec<u8>, reply::Sent) {
    let mut window = vec![0; size];
    let mut end = 0;
    let space = queue::Space::new(&mut window, &mut end);
    let pen = reply::Pen {
        terms: request.terms(),
        press: None,
        carrier: Pieces(most),
        offer: reply::Offer::default(),
        seen: desk::Desk::seen(),
    };
    let sent = send(reply::Out::new(pen, reply::Sheet::from(space)));
    window.truncate(end as usize);
    (window, sent)
}

/// no body has a length too where the wire has no end of its own
#[test]
fn empty() {
    let mut site = desk::Desk::new(0);
    let sent = site.out(desk::Desk::takes(b"")).empty(&reply::BYTES);
    let text = reply::More::from(sent).text.expect("text");
    assert_eq!(text.as_ref(), b"200|application/octet-stream||0||");
}

#[test]
fn trailers() {
    for (most, size, body, end) in [
        (100, 4096, 20, 5),
        (10, 4096, 20, 5),
        (100, 40, 20, 5),
        (100, 40, 20, 900),
        (100, 4096, 20, 900),
        (10, 2, 20, 900),
        (100, 2, 20, 5),
    ] {
        let body = "b".repeat(body);
        let (text, sent) = pieces(most, size, sark::head::Head::NONE, |out| {
            out.trailers(End(end)).write(body.as_str())
        });
        let lines = format!("x-end: {}\r\n", "e".repeat(end));
        let text = str::from_utf8(&text).expect("trailers");
        match sent {
            reply::Sent::Near(near) => {
                assert_eq!((most, size, end, near), (100, 4096, 5, body.len()));
                assert_eq!(text, format!("head|near|{body}|near|{lines}"));
            }
            sent => {
                let more = reply::More::from(sent);
                let rest = String::from_utf8_lossy(more.text.expect("rest").as_ref()).into_owned();
                let (head, tail) = rest.split_at(more.head);
                assert_eq!(format!("{text}{head}"), "head|");
                assert_eq!(tail, body);
                assert!(
                    matches!(more.then, Some(reply::Then::Lines(text)) if text.as_ref() == lines.as_bytes()),
                    "{most} {size} {end}"
                );
            }
        }
    }
    let load = || reply::Load::from(vec![b'b'; 9000]);
    let (text, sent) = pieces(100, 4096, sark::head::Head::NONE, |out| {
        out.trailers(End(3)).load(&reply::BYTES, load())
    });
    let more = reply::More::from(sent);
    assert_eq!((text.as_slice(), more.head), (b"head|".as_slice(), 0));
    assert!(
        matches!(more.then, Some(reply::Then::Lines(text)) if text.as_ref() == b"x-end: eee\r\n")
    );
}

/// where nothing is left to lend, not a letter of a text that must wait goes out; one that fits asks nobody
#[test]
fn poor() {
    use dope_manifold::io::Seen;
    use dope_test::{Clock, Turn};
    let turn = Turn::poor();
    let pass = turn.pass(Clock::tick(0));
    let seen = Seen::from(&pass);
    for (count, is_busy) in [(100, false), (5000, true), (9000, true)] {
        let text = || "b".repeat(count);
        for way in 0..3 {
            let (mut window, mut end) = ([0; 4096], 0);
            let pen = reply::Pen {
                terms: None,
                press: None,
                carrier: Pieces(1 << 14),
                offer: reply::Offer::default(),
                seen: &seen,
            };
            let out = reply::Out::new(pen, queue::Space::new(&mut window, &mut end));
            let sent = match way {
                0 => out.write(text().as_str()),
                1 => out.load(&reply::BYTES, text().into_bytes().into()),
                _ => out.trailers(End(3)).write(text().as_str()),
            };
            assert_eq!(matches!(sent, reply::Sent::Busy), is_busy, "{count} {way}");
            assert_eq!(end == 0, is_busy, "{count} {way}");
        }
    }
}

/// a packet that is nearly full: it gives what it is asked for and not a byte more
struct Packet<'a>(&'a mut [u8], &'a mut u32);

impl<'a> reply::Room<'a> for Packet<'a> {
    fn open(self, most: usize) -> reply::Sheet<'a> {
        queue::Space::new(&mut self.0[..most], self.1).into()
    }
}

/// a number has the room that it asked for, however long it is
#[test]
fn tight() {
    for power in 0..19 {
        let number = -10i64.pow(power);
        let (mut window, mut end) = ([0; 256], 0);
        let pen = reply::Pen {
            terms: None,
            press: None,
            carrier: Pieces(4096),
            offer: reply::Offer::default(),
            seen: desk::Desk::seen(),
        };
        let out = reply::Out::new(pen, Packet(&mut window, &mut end));
        let sent = out.write(sark::Text(number));
        assert!(matches!(sent, reply::Sent::Near(_)), "{number}");
        let text = format!("head|near|{number}");
        assert_eq!(&window[..end as usize], text.as_bytes());
    }
}

#[test]
fn crowded() {
    use dope::file::path::Relative;
    use dope_test::Dir;
    use sark::files::{Asset, Body, Far, Form};
    use std::{fs, io::Write as _, rc::Rc};
    let dir = Dir::new(env!("CARGO_TARGET_TMPDIR"), "crowded");
    let mut text = fs::File::create(dir.join("a.txt")).expect("create");
    text.write_all(b"01234567").expect("write");
    let open = |name| dope::file::File::from(fs::File::open(dir.join(name)).expect("open"));
    let facts = open("a.txt").facts().expect("facts");
    let name = Relative::parse(b"a.txt").expect("a name");
    let far = Far::new(Rc::new(open(".")), name.into(), facts.size);
    let (tag, body) = ((&facts).into(), Body::Far(far));
    let changed = facts.changed.to_secs().get();
    let file = Asset::new("a.txt", changed, Form { tag, body }, [None, None]);
    let file = Rc::new(file);
    let mut ask = common::Ask::new(b"", b"Range: bytes=1-7\r\n\r\n", b"");
    ask.head.wants = Some(0);
    let (text, sent) = pieces(100, 4096, ask.head, |out| file.clone().send(out));
    let later = sent.later().ok().expect("its file is not open yet");
    assert!(text.is_empty());
    let _held = later.open(Rc::new(open("a.txt"))).expect("open");
    let (front, sent) = pieces(100, 4096, ask.head, |out| file.clone().send(out));
    let more = reply::More::from(sent);
    assert!(front.starts_with(b"head|"));
    assert_eq!(more.head, 0);
    assert!(more.text.is_none());
    assert!(matches!(more.then, Some(reply::Then::File(rest)) if rest.range == (1..8)));
    let (text, sent) = pieces(100, 2, ask.head, |out| file.clone().send(out));
    let more = reply::More::from(sent);
    assert!(text.is_empty() && !more.is_lost);
    assert_eq!(more.head, front.len());
    assert_eq!(more.text.expect("head").as_ref(), front);
    assert!(matches!(more.then, Some(reply::Then::File(rest)) if rest.range == (1..8)));
    let file = Rc::new(Asset::new(
        "a.txt",
        0,
        desk::Desk::form(&[b'b'; 9000]),
        [None, None],
    ));
    let (text, sent) = pieces(100, 2, sark::head::Head::NONE, |out| file.send(out));
    let more = reply::More::from(sent);
    assert!(text.is_empty() && !more.is_lost);
    let all = more.text.expect("all");
    assert!(all.as_ref().starts_with(b"head|"));
    assert_eq!(&all.as_ref()[more.head..], &[b'b'; 9000]);
    assert!(more.then.is_none());
}

struct Own<'a>(&'a [u8]);
impl reply::Value for Own<'_> {
    fn write(&self, out: &mut reply::Sheet<'_>) {
        out.run(self.0);
    }
}

#[test]
fn values() {
    let line: &'static reply::Field = const { &reply::Field::new(sark::head::Name::answer("x-a")) };
    let places = [(4, 1), (16, 14), (17, 16), (40, 0), (40, 38)];
    for (byte, (size, at)) in (0..=255).flat_map(|byte| places.map(|place| (byte, place))) {
        let kept = if matches!(byte, 0..=8 | 10..=31 | 127) {
            b' '
        } else {
            byte
        };
        let mut text = vec![b'a'; size];
        text[size / 2] = b'\n';
        text[at] = byte;
        let mut value = vec![b'a'; size];
        value[size / 2] = b' ';
        value[at] = kept;
        for wire in [reply::Wire::One, reply::Wire::Two, reply::Wire::Three] {
            let mut outs = [const { Vec::new() }; 2];
            for (own, out) in [true, false].into_iter().zip(&mut outs) {
                let mut sheet = reply::Sheet::default();
                let mut lines = reply::Lines::new(wire, &mut sheet);
                if own {
                    lines.field(line, &Own(&text));
                } else {
                    lines.field(line, text.as_slice());
                }
                *out = sheet.into();
            }
            for out in outs {
                let is_there = out.windows(size).any(|some| some == value);
                assert!(is_there, "{wire:?} {byte} {size} {at}");
                assert!(!out.strip_suffix(b"\r\n").unwrap_or(&out).contains(&b'\n'));
            }
        }
    }
}

#[test]
fn session() {
    use sark::{
        http::{Cookie, Ticket},
        request::{Code, Text},
    };
    use std::time::Duration;
    const NAME: sark::head::Name = sark::head::Name::new("sid");
    let digits = "ab".repeat(32);
    let ticket = Text::new(digits.as_bytes(), Code::Line)
        .parse::<Ticket, _>()
        .expect("ticket");
    check(
        Cookie::session(NAME, ticket, Duration::from_secs(90)),
        &format!(
            "204||||set-cookie: sid={digits}; Path=/; Max-Age=90; HttpOnly; Secure; SameSite=Lax\r\n|"
        ),
        b"",
    );
    check(
        Cookie::end(NAME),
        "204||||set-cookie: sid=; Path=/; Max-Age=0; HttpOnly; Secure; SameSite=Lax\r\n|",
        b"",
    );
}

#[test]
fn hex() {
    use sark::{http::Hex, reply::Value};
    let hex = Hex([0, 0xaf, 255]);
    let mut out = reply::Sheet::default();
    hex.write(&mut out);
    assert_eq!(out.text(), b"00afff");
    check(
        sark::Text(hex),
        "200|text/plain; charset=utf-8||6||",
        b"00afff",
    );
}

#[test]
fn letters() {
    use o3::data::bytes::write::Fixed;
    const WIRE: reply::Wire = reply::Wire::Three;
    static KNOWN: Fixed<64> = WIRE.line("X-Frame-Options", b"deny");
    static UPPER: Fixed<64> = WIRE.line("x-frame-options", b"DENY");
    static OTHER: Fixed<64> = WIRE.line("access-control-allow-methods", b"GET");
    assert_eq!(KNOWN.as_bytes(), [0xff, 97 - 63]);
    assert!(UPPER.as_bytes().ends_with(b"DENY"));
    assert!(OTHER.as_bytes().ends_with(b"GET"));
}

#[derive(Debug)]
struct Lost<T>(&'static str, Option<T>);

impl<T> fmt::Display for Lost<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl<T: error::Error + 'static> error::Error for Lost<T> {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        self.1.as_ref().map(|cause| cause as _)
    }
}

#[test]
fn cause() {
    use dope::{Away, Unsure};
    use dope_manifold::desk::Miss;
    use std::fs::read;
    let Err(missing) = read("") else {
        panic!("an empty path");
    };
    let mut site = desk::Desk::new(0);
    for (error, code, line) in [
        (
            sark::Error::from(missing),
            "500",
            "500 Internal Server Error: No such file or directory (os error 2)",
        ),
        (
            Lost::<Away>("no rows", None).into(),
            "500",
            "500 Internal Server Error: no rows",
        ),
        (
            Lost("no database", Some(Away)).into(),
            "503",
            &format!("503 Service Unavailable: no database: {}", Away),
        ),
        (
            // what a database has answered finds no room here
            Miss::Full.into(),
            "503",
            &format!("503 Service Unavailable: {}: {}", Miss::Full, Away),
        ),
        (
            Lost("INCR", Some(Unsure)).into(),
            "502",
            &format!("502 Bad Gateway: INCR: {}", Unsure),
        ),
        (
            sark::Status::BAD_GATEWAY.cause("shop is silent"),
            "502",
            "502 Bad Gateway: shop is silent",
        ),
    ] {
        let sent = reply::Response::send(error, site.out(reply::Offer::default()));
        let more = reply::More::from(sent);
        let text = more.text.expect("text");
        assert!(text.as_ref().starts_with(code.as_bytes()));
        assert_eq!(more.error.expect("cause").to_string(), line);
    }
}

#[derive(tent::Template)]
#[template(source = r#"p "hi""#)]
struct Page;

#[test]
fn html() {
    use sark::http::Html;
    check(
        Html(Page),
        "200|text/html; charset=utf-8|identity|9||",
        b"<p>hi</p>",
    );
    #[derive(tent::Template)]
    #[template(source = "p \"secret\"\n- let _ = result?", error = sark::Error)]
    struct Broken {
        result: sark::Result<()>,
    }
    check(
        Html(Broken {
            result: Err(sark::Status::BAD_REQUEST.into()),
        }),
        "400|||0||",
        b"",
    );
}

/// a text of so many letters as JSON, which says that they are no fewer than `least`
struct Blind {
    size: usize,
    least: usize,
}

impl sark::Encode for Blind {
    fn encode(&self, out: &mut json::Writer<'_>) {
        out.string(&"x".repeat(self.size - 2));
    }

    fn least(&self) -> usize {
        self.least
    }
}

impl reply::Response for Blind {
    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        out.json(&self)
    }
}

/// a length stands in as many places as it has figures, wherever its body ends in the window
#[test]
fn widths() {
    const SIZES: [usize; 8] = [2, 9, 10, 99, 100, 999, 1000, 1001];
    let plain = reply::Offer::default();
    let silent = reply::Offer {
        is_silent: true,
        ..plain
    };
    for (size, least) in SIZES
        .into_iter()
        .flat_map(|size| [0, size, 10 * size].map(|least| (size, least)))
    {
        let text = format!("\"{}\"", "x".repeat(size - 2));
        for room in (0..64).chain(size + 20..size + 80) {
            let mut site = desk::Desk::new(room);
            for (offer, body) in [(plain, text.as_str()), (silent, "")] {
                assert_eq!(
                    String::from_utf8_lossy(&site.send(offer, Blind { size, least })),
                    format!("200|application/json||{size}||{body}")
                );
                assert_eq!(
                    String::from_utf8_lossy(&site.send(offer, (READ, Blind { size, least }))),
                    format!("200|application/json||{size}|allow: GET, HEAD\r\n|{body}")
                );
            }
        }
    }
}

struct Fail;

impl reply::Body for Fail {
    const MEDIA: &'static reply::Media = &reply::HTML;

    fn write(self, out: &mut reply::Sheet<'_>, head: impl write::Phrase) -> sark::Result<()> {
        out.run((head, "secret"));
        Err(sark::Error::literal(sark::Status::BAD_REQUEST, "bad"))
    }
}

impl reply::Response for Fail {
    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        out.write(self)
    }
}

#[test]
fn places() {
    let long = "x".repeat(1024);
    let plain = reply::Offer::default();
    let silent = reply::Offer {
        is_silent: true,
        ..plain
    };
    for size in 0..400 {
        let mut site = desk::Desk::new(size);
        let media = "text/plain; charset=utf-8";
        for (offer, body) in [(plain, "body"), (silent, "")] {
            assert_eq!(
                String::from_utf8_lossy(&site.send(offer, (READ, "body"))),
                format!("200|{media}||4|allow: GET, HEAD\r\n|{body}")
            );
            assert_eq!(
                String::from_utf8_lossy(&site.send(offer, sark::Text(("bo", "dy")))),
                format!("200|{media}||4||{body}")
            );
        }
        for (offer, body) in [(plain, long.as_str()), (silent, "")] {
            assert_eq!(
                String::from_utf8_lossy(&site.send(offer, sark::Text(long.as_str()))),
                format!("200|{media}||1024||{body}")
            );
        }
        for (offer, body) in [(plain, "load"), (silent, "")] {
            assert_eq!(
                String::from_utf8_lossy(&site.send(offer, b"load".to_vec())),
                format!("200|application/octet-stream||4||{body}")
            );
        }
        for (offer, body, coding) in [
            (plain, "bad", ""),
            (silent, "", ""),
            (desk::Desk::takes(b"gzip"), "bad", "identity"),
        ] {
            assert_eq!(
                String::from_utf8_lossy(&site.send(offer, Fail)),
                format!("400|{media}|{coding}|3||{body}")
            );
        }
        packed(
            &site.send(desk::Desk::takes(b"gzip"), sark::Text(long.as_str())),
            &long,
        );
        let text = site.send(
            reply::Offer {
                is_silent: true,
                ..desk::Desk::takes(b"gzip")
            },
            sark::Text(long.as_str()),
        );
        assert!(text.starts_with(b"200|text/plain; charset=utf-8|gzip|") && text.ends_with(b"||"));
    }
}

fn packed(text: &[u8], like: &str) {
    use sark::press::Press;
    let mut parts = text.splitn(6, |byte| *byte == b'|').skip(2);
    assert_eq!(parts.next(), Some(b"gzip".as_slice()));
    let size = String::from_utf8_lossy(parts.next().expect("size")).into_owned();
    let body = parts.nth(1).expect("body");
    assert_eq!(size.trim_start(), body.len().to_string());
    assert_eq!(
        Press::unpack(body, like.len() as u32).as_deref(),
        Ok(like.as_bytes())
    );
}

#[test]
fn stays() {
    let long = "a line of text that packs well\n".repeat(4000);
    let mut site = desk::Desk::new(4096);
    let text = site.send(desk::Desk::takes(b"gzip"), long.as_str());
    packed(&text, &long);
    assert!(site.window.starts_with(&text));
}

#[test]
fn coding() {
    let input = "x".repeat(1024);
    for (offer, body, header) in [
        (
            desk::Desk::takes(b"gzip"),
            &input[..1023],
            "identity|1023||",
        ),
        (desk::Desk::takes(b""), &input, "identity|1024||"),
        (desk::Desk::takes(b"identity"), &input, "identity|1024||"),
        (reply::Offer::default(), &input, "|1024||"),
    ] {
        for size in [0, 40, 100, 200, 290, 4096] {
            assert_eq!(
                String::from_utf8_lossy(&desk::Desk::new(size).send(offer, body)),
                format!("200|text/plain; charset=utf-8|{header}{body}")
            );
        }
    }
    let bytes = desk::Desk::new(4096).send(desk::Desk::takes(b"gzip"), input.as_bytes());
    assert!(bytes.starts_with(b"200|application/octet-stream||1024||xxx"));
    let text = desk::Desk::new(4096).send(desk::Desk::takes(b"gzip"), input.as_str());
    packed(&text, &input);
}

#[test]
fn lines() {
    for (len, digits) in [
        (0, &[0][..]),
        (126, &[126]),
        (127, &[127, 0]),
        (254, &[127, 127]),
        (255, &[127, 128, 1]),
        (20_000, &[127, 161, 155, 1]),
    ] {
        let text = "a".repeat(len);
        for (wire, prefix) in [
            (reply::Wire::One, b"x-field: ".as_slice()),
            (reply::Wire::Two, b"\0\x07x-field"),
            (reply::Wire::Three, b"\x27\0x-field"),
        ] {
            let mut out = reply::Sheet::default();
            const NAME: &reply::Field = &reply::Field::new(sark::head::Name::answer("x-field"));
            reply::Lines::new(wire, &mut out).field(NAME, &text);
            let body = out.text().strip_prefix(prefix).expect("literal name");
            if wire == reply::Wire::One {
                assert_eq!(body.strip_suffix(b"\r\n"), Some(text.as_bytes()));
            } else {
                assert_eq!(body.strip_prefix(digits), Some(text.as_bytes()));
            }
        }
    }
}

/// what is secret says so to every peer behind the first, over each wire and with each form of a name
#[test]
fn secret() {
    use sark::reply::Secret;
    const OWN: &reply::Field = &reply::Field::new(sark::head::Name::answer("x-key"));
    const COOKIE: &reply::Field = &reply::Field::new(sark::head::Name::answer("set-cookie"));
    for (wire, own, cookie) in [
        (
            reply::Wire::One,
            b"x-key: 1\r\n".as_slice(),
            b"set-cookie: 1\r\n".as_slice(),
        ),
        (reply::Wire::Two, b"\x10\x05x-key\x011", b"\x1f\x28\x011"),
        (reply::Wire::Three, b"\x35x-key\x011", b"\x7e\x011"),
    ] {
        let mut out = reply::Sheet::default();
        let mut lines = reply::Lines::new(wire, &mut out);
        lines.field(OWN, &Secret(1));
        // whoever writes a cookie need not say so
        lines.field(COOKIE, &Some(1));
        lines.field(OWN, &Secret(None::<u8>));
        assert_eq!(out.text(), [own, cookie].concat(), "{wire:?}");
        let mut plain = reply::Sheet::default();
        reply::Lines::new(wire, &mut plain).field(OWN, &1);
        assert_eq!(plain.text() == own, wire == reply::Wire::One);
    }
    assert_eq!(format!("{:?}", Secret("key")), "Secret");
}

#[test]
fn refusals() {
    use sark::{Decode, Query};
    #[derive(Decode, Debug, PartialEq)]
    struct Json {
        n: u8,
    }
    #[derive(Query, Debug)]
    struct Find {
        #[query(clamp = 1..=9)]
        size: u8,
    }
    assert_eq!(
        common::Ask::new(b"size=9", b"", b"")
            .pick::<Find, _>()
            .expect("size")
            .size,
        9
    );
    let json = |body: &str| {
        let ask = common::Ask::new(b"", b"", body.as_bytes());
        let Err(refusal) = ask.pick::<Json, _>() else {
            panic!("{body}");
        };
        refusal
    };
    let find = |query: &str| {
        let ask = common::Ask::new(query.as_bytes(), b"", b"");
        let Err(refusal) = ask.pick::<Find, _>() else {
            panic!("{query}");
        };
        refusal
    };
    let broken = ("400", "invalid body");
    let member = ("422", "invalid n");
    let size = ("422", "invalid size");
    let mut site = desk::Desk::new(0);
    for (refusal, (code, body)) in [
        (json(r#"{"n":1"#), broken),
        (json(r#"{"n":"x""#), broken),
        (json(r#"{"n":"\q"}"#), broken),
        (json("{}"), member),
        (json(r#"{"n":"x"}"#), member),
        (json(r#"{"n":300}"#), member),
        (json(r#"{"n":1.5}"#), member),
        (json(r#"{"n":1,"n":1}"#), member),
        (find("size=%zz"), ("400", "invalid size")),
        (find("size=x"), size),
        (find("size=500"), size),
        (find("size=10"), size),
        (find("size="), size),
        (find(""), size),
    ] {
        let bytes = site.send(reply::Offer::default(), refusal);
        let mut parts = bytes.splitn(6, |byte| *byte == b'|');
        assert_eq!(parts.next(), Some(code.as_bytes()));
        assert_eq!(parts.next(), Some(b"text/plain; charset=utf-8".as_slice()));
        assert_eq!(parts.nth(3), Some(body.as_bytes()));
    }
}
