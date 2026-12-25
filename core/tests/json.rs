// Our derives must emit no unnecessary qualifications.
#![deny(unused_qualifications)]

pub mod common;

use o3::{
    data::bytes::{self, write},
    proof::{range, width},
};
use sark::{http, reply, request};
use std::{borrow, fmt, num, ops, slice};

const INPUT: &[u8] = br#"{"user_id":7,"event_id":9,"message":"hello"}"#;

#[derive(Debug, sark::Decode)]
#[json(strict, validate(message: String))]
struct Event {
    #[json(name = "user_id")]
    user: range::Fitted<num::NonZeroI64, range::Between<1, { i64::MAX as u64 }>>,
    #[json(name = "event_id")]
    event: range::Fitted<num::NonZeroI64, range::Between<1, { i64::MAX as u64 }>>,
}

#[test]
fn hooks() {
    let ok = sark::json::Reader::parse::<Event, _>(INPUT).expect("hook");
    assert_eq!((ok.user.get().get(), ok.event.get().get()), (7, 9));
    for text in [
        r#"{"user_id":7, "message":"x","event_id" : 9}"#,
        r#"{"mess\u0061ge":"x","event_id":9,"user_id":7}"#,
    ] {
        let event = sark::json::Reader::parse::<Event, _>(text.as_bytes()).expect("order");
        assert_eq!((event.user.get().get(), event.event.get().get()), (7, 9));
    }
    for (bad, cause, name) in [
        (
            r#"{"user_id":7,"event_id":9}"#,
            request::Invalid::Missing,
            Some("message"),
        ),
        (r#"{"message":0}"#, request::Invalid::Type, Some("message")),
        (
            r#"{"message":"","message":""}"#,
            request::Invalid::Twice,
            Some("message"),
        ),
        (
            r#"{"user_id":7,"user\u005fid":9}"#,
            request::Invalid::Twice,
            Some("user_id"),
        ),
        (r#"{"user_id":0}"#, request::Invalid::Range, Some("user_id")),
        (
            r#"{"user_id":1.5}"#,
            request::Invalid::Type,
            Some("user_id"),
        ),
        (r#"{"extra":true}"#, request::Invalid::Unknown, None),
        ("[]", request::Invalid::Type, None),
        (
            r#"{"user_id":7,"event_id":9,"message":"x","event_id":8}"#,
            request::Invalid::Twice,
            Some("event_id"),
        ),
        (
            r#"{"user_id":7,"event_id":9,"message":"x",}"#,
            request::Invalid::Byte,
            None,
        ),
        (
            r#"{"user_id":7 "event_id":9}"#,
            request::Invalid::Byte,
            None,
        ),
        (r#"{"message":0,"user_id":7"#, request::Invalid::End, None),
        (r#"{"message":0} x"#, request::Invalid::Byte, None),
    ] {
        let Err(error) = sark::json::Reader::parse::<Event, _>(bad.as_bytes()) else {
            panic!("{bad}");
        };
        assert_eq!((error.cause, error.name), (cause, name), "{bad}");
    }
    for end in 0..INPUT.len() {
        assert!(sark::json::Reader::parse::<Event, _>(&INPUT[..end]).is_err());
    }
}

#[derive(Debug, PartialEq, sark::Encode, sark::Decode)]
struct Data<'a, T> {
    label: &'a str,
    data: T,
    #[json(default)]
    cost: i32,
    #[json(omit)]
    extra: Option<Option<bool>>,
}

#[derive(sark::Encode)]
struct Outer<'a> {
    #[json(flatten)]
    inner: &'a Data<'a, u8>,
    #[json(name = "a\"b")]
    last: bool,
}

#[test]
fn fields() {
    let value: Data<'_, u8> =
        sark::json::Reader::parse(br#"{"label":"one","data":5,"more":[{},null]}"#).expect("fields");
    assert_eq!(
        common::Text::write(&value),
        r#"{"label":"one","data":5,"cost":0}"#
    );
    assert_eq!(
        common::Text::write(&Outer {
            inner: &value,
            last: true
        }),
        r#"{"label":"one","data":5,"cost":0,"a\"b":true}"#
    );
    let data = Data {
        extra: Some(None),
        ..value
    };
    let bytes = common::Text::write(&data);
    assert!(bytes.ends_with(r#","extra":null}"#));
    assert_eq!(
        sark::json::Reader::parse::<Data<'_, u8>, _>(bytes.as_bytes())
            .expect("null")
            .extra,
        None
    );
}

#[derive(Debug, PartialEq, sark::Encode, sark::Decode)]
#[json(case = "snake_case")]
enum State {
    InQueue,
    Ready,
}

#[derive(Debug, PartialEq, sark::Encode, sark::Decode)]
struct Id(u16);

const POST: usize = 4;

#[derive(Debug, PartialEq, sark::Encode, sark::Decode)]
#[json(tag = "kind", case = "snake_case", strict)]
enum Command {
    Online,
    Post {
        #[json(bytes = POST)]
        body: String,
        id: Id,
    },
}

#[test]
fn variants() {
    assert_eq!(common::Text::write(&State::InQueue), r#""in_queue""#);
    assert_eq!(
        sark::json::Reader::parse::<State, _>(br#""Ready""#).map_err(|error| error.cause),
        Err(request::Invalid::Unknown)
    );
    assert_eq!(
        sark::json::Reader::parse::<State, _>(br#""ready""#).expect("unit"),
        State::Ready
    );
    let post =
        sark::json::Reader::parse::<Command, _>(br#"{"body":"\ud83d\ude00","kind":"post","id":1}"#)
            .expect("late");
    assert_eq!(
        common::Text::write(&post),
        r#"{"kind":"post","body":"😀","id":1}"#
    );
    for item in [Command::Online, post] {
        assert_eq!(
            sark::json::Reader::parse::<Command, _>(common::Text::write(&item).as_bytes())
                .expect("tag"),
            item
        );
    }
    for (bad, cause, name) in [
        (
            r#"{"kind":"post","body":"😀!"}"#,
            request::Invalid::Long,
            Some("body"),
        ),
        (
            r#"{"kind":"online","body":1}"#,
            request::Invalid::Unknown,
            None,
        ),
        (
            r#"{"kind":"online","kind":"online"}"#,
            request::Invalid::Twice,
            Some("kind"),
        ),
        (r#"{"kind":"off"}"#, request::Invalid::Unknown, None),
        ("{}", request::Invalid::Missing, Some("kind")),
    ] {
        let Err(error) = sark::json::Reader::parse::<Command, _>(bad.as_bytes()) else {
            panic!("{bad}");
        };
        assert_eq!((error.cause, error.name), (cause, name), "{bad}");
    }
}

#[test]
fn strings() {
    assert!(matches!(
        sark::json::Reader::parse::<borrow::Cow<'_, str>, _>(br#""plain""#),
        Ok(borrow::Cow::Borrowed("plain"))
    ));
    let esc = br#""a\b\f\n\r\t\\\/\"\u0000\uD834\udd1e""#;
    assert_eq!(
        sark::json::Reader::parse::<&str, _>(esc).map_err(|error| error.cause),
        Err(request::Invalid::Type)
    );
    assert_eq!(
        sark::json::Reader::parse::<String, _>(esc).expect("escape"),
        "a\x08\x0c\n\r\t\\/\"\0𝄞"
    );
    for end in 0..esc.len() {
        assert!(sark::json::Reader::parse::<String, _>(&esc[..end]).is_err());
    }
}

#[derive(Debug, PartialEq, sark::Decode, sark::Encode)]
struct Units {
    at: u8,
    done: (),
    list: Vec<()>,
}

#[test]
fn unit() {
    let units = Units {
        at: 1,
        done: (),
        list: vec![(); 2],
    };
    let text = br#"{"at":1,"done":null,"list":[null,null]}"#;
    assert_eq!(common::Text::write(&()), "null");
    assert_eq!(common::Text::write(&units).as_bytes(), text);
    assert_eq!(sark::json::Reader::parse::<Units, _>(text), Ok(units));
    for bad in ["[]", "0", "nul", "{}"] {
        let Err(error) = sark::json::Reader::parse::<(), _>(bad.as_bytes()) else {
            panic!("{bad}");
        };
        assert_eq!(error.cause == request::Invalid::Type, bad != "nul", "{bad}");
    }
}

fn limits<T>(min: T, max: T)
where
    T: width::Bitwidth<Naked = T>
        + sark::Encode
        + for<'a> sark::Decode<'a>
        + fmt::Debug
        + fmt::Display,
    T::Ordinate: sark::Encode + for<'a> sark::Decode<'a> + fmt::Debug,
{
    for n in [min, max] {
        let text = n.to_string();
        assert_eq!(sark::json::Reader::parse::<T, _>(text.as_bytes()), Ok(n));
        assert_eq!(common::Text::write(&n), text);
        if let Ok(word) = T::Ordinate::try_from(n) {
            assert_eq!(
                sark::json::Reader::parse::<T::Ordinate, _>(common::Text::write(&word).as_bytes()),
                Ok(word)
            );
            let overflow = format!("{n}0");
            let Err(error) = sark::json::Reader::parse::<T, _>(overflow.as_bytes()) else {
                panic!("{overflow}");
            };
            assert_eq!(error.cause, request::Invalid::Range);
        }
    }
    let Err(zero) = sark::json::Reader::parse::<T::Ordinate, _>(b"0") else {
        panic!("zero");
    };
    assert_eq!(zero.cause, request::Invalid::Range);
}

#[test]
fn borders() {
    limits(u8::MIN, u8::MAX);
    limits(u16::MIN, u16::MAX);
    limits(u32::MIN, u32::MAX);
    limits(u64::MIN, u64::MAX);
    limits(u128::MIN, u128::MAX);
    limits(usize::MIN, usize::MAX);
    limits(i8::MIN, i8::MAX);
    limits(i16::MIN, i16::MAX);
    limits(i32::MIN, i32::MAX);
    limits(i64::MIN, i64::MAX);
    limits(i128::MIN, i128::MAX);
    limits(isize::MIN, isize::MAX);
    for bad in ["-01", "01", "+1", "1.0", "2e1"] {
        assert!(sark::json::Reader::parse::<i32, _>(bad.as_bytes()).is_err());
    }
    assert_eq!(sark::json::Reader::parse::<i32, _>(b"-0"), Ok(0));
    assert!(sark::json::Reader::parse::<range::Fitted<u8, range::Between<1, 5>>, _>(b"6").is_err());
    for n in [f64::MIN, f64::MAX, f64::MIN_POSITIVE, -0.0, 0.1] {
        assert_eq!(
            sark::json::Reader::parse::<f64, _>(common::Text::write(&n).as_bytes())
                .expect("float")
                .to_bits(),
            n.to_bits()
        );
    }
    for n in [f32::MIN, f32::MAX, f32::MIN_POSITIVE, 0.1] {
        assert_eq!(
            sark::json::Reader::parse::<f32, _>(common::Text::write(&n).as_bytes()),
            Ok(n)
        );
    }
    assert_eq!(
        common::Text::write(&(f64::INFINITY, f32::NAN)),
        "[null,null]"
    );
    assert_eq!(
        sark::json::Reader::parse::<f32, _>(b"1e39").map_err(|error| error.cause),
        Err(request::Invalid::Range)
    );
    assert_eq!(
        sark::json::Reader::parse::<f64, _>(b"1e400").map_err(|error| error.cause),
        Err(request::Invalid::Range)
    );
}

#[test]
fn lists() {
    assert_eq!(
        sark::json::Reader::parse::<(), _>(common::Text::write(&()).as_bytes()),
        Ok(())
    );
    let list = (true, [1u16, 2], vec![Some(3), None], Box::new(("abc",)));
    assert_eq!(
        sark::json::Reader::parse(common::Text::write(&list).as_bytes()),
        Ok(list)
    );
    for bad in ["[]", "[1]", "[1,2,3]", "[1,2,]"] {
        assert!(sark::json::Reader::parse::<[u8; 2], _>(bad.as_bytes()).is_err());
    }
}

#[test]
fn random() {
    use dope_test::Dice;
    use fmt::Write;
    let mut dice = Dice(7);
    for _ in 0..512 {
        let mut text = String::new();
        let mut naive = String::from("\"");
        for _ in 0..32 {
            let ch = char::from(dice.roll(256) as u8);
            text.push(ch);
            match ch {
                '"' | '\\' => {
                    naive.push('\\');
                    naive.push(ch);
                }
                '\x00'..='\x1f' => write!(naive, "\\u{:04x}", ch as u32).expect("string"),
                _ => naive.push(ch),
            }
        }
        naive.push('"');
        assert_eq!(
            sark::json::Reader::parse::<String, _>(naive.as_bytes()),
            Ok(text.clone())
        );
        assert_eq!(
            sark::json::Reader::parse::<String, _>(common::Text::write(&text).as_bytes()),
            Ok(text)
        );
    }
}

#[derive(sark::Encode)]
struct Rating {
    score: u64,
    count: u64,
}

#[test]
fn window() {
    #[derive(sark::Encode)]
    struct Line<'a> {
        id: i64,
        live: bool,
        name: &'a str,
        count: u64,
        tail: &'a str,
    }

    let mut bytes = [0; 192];
    let home = bytes.as_ptr_range();
    for len in 0..=33 {
        let mut name: String = ('A'..='Z').cycle().take(len).collect();
        for (escape, tail) in [("", ""), ("\t\"\\\0α", r#"\t\"\\\u0000α"#)] {
            let live = len % 2 == 0;
            let want = format!(
                r#"{{"id":-9223372036854775808,"live":{live},"name":"{name}{tail}","count":18446744073709551615,"tail":"{name}"}}"#
            );
            name.push_str(escape);
            let line = Line {
                id: i64::MIN,
                live,
                name: &name,
                count: u64::MAX,
                tail: &name[..len],
            };
            for size in (0..=want.len()).chain([want.len() + 16, bytes.len()]) {
                use dope::queue::Space;
                let mut end = 0;
                let space = Space::new(&mut bytes[..size], &mut end);
                let mut out = sark::json::Writer::new(space.into());
                sark::Encode::encode(&line, &mut out);
                let (mut sheet, result) = out.finish();
                result.expect("write");
                assert_eq!(sheet.text(), want.as_bytes());
                let is_home = home.contains(&sheet.text().as_ptr());
                assert!(is_home || size <= want.len() || !tail.is_empty());
                drop(sheet);
                assert_eq!(end, 0);
            }
        }
    }
}

#[test]
fn failure() {
    let mut out = sark::json::Writer::new(reply::Sheet::default());
    out.raw("start");
    out.fail(sark::Status::FORBIDDEN.into());
    out.fail(sark::Status::NOT_FOUND.into());
    out.string("late");
    out.number(0u8);
    out.float(3.0);
    out.raw("late");
    let Err(error) = out.finish().1 else {
        panic!("a failed value");
    };
    assert_eq!(error.parts().0, sark::Status::FORBIDDEN);
}

#[test]
fn argument() {
    use crate::common::Ask;
    use sark::{
        Refusal, Verb,
        request::{Argument, Media},
    };
    let mut ask = Ask::new(b"", b"", INPUT);
    ask.head.verb = Verb::Post;
    assert_eq!(Event::BODY, Some(Media::Json));
    assert_eq!(ask.pick::<Event, _>().expect("json").user.get().get(), 7);
    assert!(matches!(
        Ask::new(b"", b"", b"{}").pick::<Event, _>(),
        Err(Refusal::Wrong(wrong)) if wrong.name == "message"
    ));
    let part = request::Text::new(b"a%22", request::Code::Path)
        .parse::<request::Segment<2>, _>()
        .expect("segment");
    assert_eq!(
        common::Text::write(&(http::Hex([0xab, 0]), part)),
        r#"["ab00","a\""]"#
    );
}

#[derive(Clone, Copy)]
struct Pair(u16, u8);

impl<'s> write::Record for &'s Pair {
    type Shape = Rating;
    type Fields = (&'s u16, &'s u8);
    fn fields(self) -> Self::Fields {
        (&self.0, &self.1)
    }
}

struct Pairs<'a>(&'a [Result<Pair, sark::Status>]);

impl write::Records for Pairs<'_> {
    type Row<'r> = Pair;
    type Error = sark::Status;
    type Walk<'a>
        = slice::Iter<'a, Result<Pair, sark::Status>>
    where
        Self: 'a;

    fn walk(&self) -> Self::Walk<'_> {
        self.0.iter()
    }

    fn least(&self) -> usize {
        self.0.len()
    }

    fn next(
        walk: &mut slice::Iter<'_, Result<Pair, sark::Status>>,
    ) -> Option<Result<Pair, sark::Status>> {
        walk.next().copied()
    }
}

#[derive(sark::Encode)]
struct Town {
    name: String,
    rating: Rating,
    near: Vec<String>,
    sea: Option<bool>,
}

struct Spot<'r>(&'r str, Pair, [&'r str; 2], Option<bool>);

impl<'s, 'r> write::Record for &'s Spot<'r> {
    type Shape = Town;
    type Fields = (&'s &'r str, &'s Pair, &'s [&'r str; 2], &'s Option<bool>);
    fn fields(self) -> Self::Fields {
        (&self.0, &self.1, &self.2, &self.3)
    }
}

/// so many rows, each of which lives only until the next one is asked for
struct Spots(u8);

impl write::Records for Spots {
    type Row<'r> = Spot<'r>;
    type Error = sark::Status;
    type Walk<'a> = (ops::Range<u8>, String);

    fn walk(&self) -> Self::Walk<'_> {
        (0..self.0, String::new())
    }

    fn least(&self) -> usize {
        self.0.into()
    }

    fn next<'r>(
        (left, name): &'r mut (ops::Range<u8>, String),
    ) -> Option<Result<Spot<'r>, sark::Status>> {
        let n = left.next()?;
        *name = format!("\"{n}\" & a name of more than sixteen letters");
        let sea = [None, Some(true), Some(false)][usize::from(n) % 3];
        Some(Ok(Spot(name, Pair(n.into(), n), [name, "é"], sea)))
    }
}

/// the shortest value of each kind is as long as it says before it is written
#[test]
fn least() {
    use sark::json::Each;
    use std::collections::BTreeMap;
    fn same(value: &impl sark::Encode) {
        assert_eq!(value.least(), common::Text::write(value).len());
    }
    same(&(0u8, "", true, ()));
    same(&[Some((0u32, 0.0)), None]);
    same(&vec![vec![""; 3]; 3]);
    same(&Vec::<Option<u32>>::new());
    same(&Each([0u64; 500].iter()));
    same(&sark::json::Pairs(vec![("", 0u8), ("", 0)]));
    same(&BTreeMap::from([("", [0u8; 0])]));
}

/// rows that are alike are guessed to the letter, and only the first of them is asked
#[test]
fn guess() {
    use sark::Encode as _;
    let town = |name: &str| Town {
        name: name.into(),
        rating: Rating { score: 0, count: 0 },
        near: vec!["one".into(), "two".into()],
        sea: Some(true),
    };
    for count in [0, 1, 2, 40] {
        let towns: Vec<_> = (0..count).map(|_| town("here")).collect();
        let size = common::Text::write(&towns).len();
        assert!(size - towns.guess() <= count, "{count}");
        assert_eq!((&towns, Some(&towns)).guess(), (&towns, &towns).least());
    }
    assert_eq!(
        [town("a"), town("a longer name")].guess(),
        [town("a"), town("b")].least()
    );
}

#[test]
fn lent() {
    let lone = Town {
        name: String::from("\"0\" & a name of more than sixteen letters"),
        rating: Rating { score: 0, count: 0 },
        near: vec![
            "\"0\" & a name of more than sixteen letters".into(),
            "é".into(),
        ],
        sea: None,
    };
    let alone = common::Text::write(&lone);
    for count in [0, 1, 9] {
        let least = sark::Encode::least(&Spots(count));
        let size = common::Text::write(&Spots(count)).len();
        assert!(
            least <= size && size <= 2 + 4 * least,
            "{count} {least} {size}"
        );
    }
    answer(Spots(0), "[]");
    answer(Spots(1), &format!("[{alone}]"));
    let mut wants = Vec::new();
    for n in 0..200 {
        let name = format!("\\\"{n}\\\" & a name of more than sixteen letters");
        let sea = ["null", "true", "false"][n % 3];
        wants.push(format!(
            r#"{{"name":"{name}","rating":{{"score":{n},"count":{n}}},"near":["{name}","é"],"sea":{sea}}}"#
        ));
    }
    assert_eq!(wants[0], alone);
    answer(Spots(200), &format!("[{}]", wants.join(",")));
    #[derive(sark::Encode)]
    struct Found {
        items: Spots,
        count: u8,
    }
    for count in 0..3 {
        let items = wants[..count.into()].join(",");
        let found = Found {
            items: Spots(count),
            count,
        };
        answer(found, &format!(r#"{{"items":[{items}],"count":{count}}}"#));
    }
}

struct Said<T>(T);

impl<T> bytes::json::Trusted for Said<T> {
    type Text = T;

    fn into_text(self) -> T {
        self.0
    }
}

#[test]
fn unread() {
    use o3::data::bytes::{json::Raw, write::Unread};
    #[derive(sark::Encode)]
    struct Line<'a> {
        name: Unread<'a>,
        near: [Option<Unread<'a>>; 2],
        note: Raw<Unread<'a>>,
        size: Raw<String>,
    }
    for (bytes, is_sure, name, note) in [
        (*b"\"\xc3\xa9\" goes on", true, r#"\"é\""#, "\"é\""),
        (*b"\"\xc3\xff\" goes on", false, r#"\""#, "\""),
    ] {
        use o3::data::bytes::{text::Front, write::Jury};
        let mut jury = Jury::new();
        let (front, _) = Front::split(&bytes, 4).expect("four bytes");
        let text = Unread::new(front, &jury);
        let line = Line {
            name: text,
            near: [None, Some(text)],
            note: Said(text).into(),
            size: Said(String::from("[4]")).into(),
        };
        let want =
            format!(r#"{{"name":"{name}","near":[null,"{name}"],"note":{note},"size":[4]}}"#);
        assert_eq!(common::Text::write(&line), want);
        assert_eq!(jury.is_sure(), is_sure);
    }
}

fn answer<M>(value: impl sark::Response<M>, text: &str) {
    sent(value, "application/json", text);
}

fn sent<M>(value: impl sark::Response<M>, media: &str, text: &str) {
    use crate::common::desk::Desk;
    use sark::reply::Offer;
    let bytes = Desk::new(0).send(Offer::default(), value);
    let mut parts = bytes.splitn(6, |byte| *byte == b'|');

    assert_eq!(parts.nth(1), Some(media.as_bytes()));
    assert_eq!(parts.nth(3), Some(text.as_bytes()));
}

#[test]
fn answers() {
    use sark::Error;
    let row = Pair(7, 9);
    let rows = [Ok(row), Ok(Pair(1, 2))];
    let both = r#"[{"score":7,"count":9},{"score":1,"count":2}]"#;
    answer(row, r#"{"score":7,"count":9}"#);
    answer(Pairs(&rows), both);
    answer(Ok::<_, Error>(Pairs(&rows)), both);
    answer((sark::Status::OK, Pairs(&rows)), both);
    answer(&Rating { score: 7, count: 9 }, r#"{"score":7,"count":9}"#);
    answer(Id(9), "9");
    answer(true, "true");
    let mut out = sark::json::Writer::new(reply::Sheet::default());
    let failed = [Ok(row), Err(sark::Status::FORBIDDEN), Ok(row)];
    sark::Encode::encode(&Pairs(&failed), &mut out);
    let Err(error) = out.finish().1 else {
        panic!("a failed row");
    };
    assert_eq!(error.parts().0, sark::Status::FORBIDDEN);
}

struct Held<T>(T);

impl<M, T: sark::Response<M>> sark::Response<M> for Held<T> {
    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        self.0.send(out)
    }
}

/// what an application wraps around any answer goes out as that does
#[test]
fn wrapped() {
    let row = Pair(7, 9);
    answer(Held(7u8), "7");
    answer(Held(Ok::<_, sark::Status>(true)), "true");
    answer(Held(row), r#"{"score":7,"count":9}"#);
    answer(Held(Pairs(&[Ok(row)])), r#"[{"score":7,"count":9}]"#);
    answer(
        Held(Rating { score: 7, count: 9 }),
        r#"{"score":7,"count":9}"#,
    );
}

struct Mark(u8);

impl sark::Encode for Mark {
    fn encode(&self, out: &mut sark::json::Writer<'_>) {
        out.number(self.0);
    }
}

#[test]
fn answered() {
    use std::num::NonZeroU8;
    let rating = || Rating { score: 7, count: 9 };
    let member = r#"[{"score":7,"count":9},{"score":7,"count":9}]"#;
    answer(vec![rating(), rating()], member);
    answer([rating(), rating()], member);
    answer([rating(), rating()].as_slice(), member);
    answer(
        vec![Some(rating()), None],
        r#"[{"score":7,"count":9},null]"#,
    );
    answer(vec![Id(1), Id(2)], "[1,2]");
    answer(vec![Mark(1), Mark(2)], "[1,2]");
    answer(vec![true, false], "[true,false]");
    answer(vec![1u16, 2], "[1,2]");
    answer(vec![-1i8, 2], "[-1,2]");
    answer(vec![u128::MAX], "[340282366920938463463374607431768211455]");
    answer(vec![NonZeroU8::MIN], "[1]");
    answer(NonZeroU8::MIN, "1");
    answer(vec![0.5f32, 2.0], "[0.5,2]");
    answer(vec![0.1f64, f64::NAN, -0.0, 1e300], "[0.1,null,-0.0,1e300]");
    answer(vec!["a", "\"b\n"], r#"["a","\"b\n"]"#);
    answer(["a", "b"], r#"["a","b"]"#);
    answer(["a", "b"].as_slice(), r#"["a","b"]"#);
    answer(vec![String::from("a")], r#"["a"]"#);
    answer(vec![borrow::Cow::Borrowed("a")], r#"["a"]"#);
    answer(vec![Box::new(1u32)], "[1]");
    answer(vec![&1u32], "[1]");
    answer(vec![Some("a"), None], r#"["a",null]"#);
    answer(vec![Some(1u8), None], "[1,null]");
    answer(vec![vec![1u8, 2], vec![]], "[[1,2],[]]");
    answer(vec![[1u8, 2]], "[[1,2]]");
    answer(vec![(1u8, "a")], r#"[[1,"a"]]"#);
    answer(vec![()], "[null]");
    answer(vec![http::Hex([171u8])], r#"["ab"]"#);
    let word = request::Text::new(b"a", request::Code::Path).parse::<request::Segment<1>, _>();
    answer(vec![word.expect("word")], r#"["a"]"#);
    answer(Vec::<u64>::new(), "[]");
    answer([0u64; 0], "[]");
    sent(b"ab".to_vec(), "application/octet-stream", "ab");
    sent(b"ab".as_slice(), "application/octet-stream", "ab");
    sent(*b"ab", "application/octet-stream", "ab");
}
