// Our derives must emit no unnecessary qualifications.
#![deny(unused_qualifications)]

pub mod common;

use sark::{json, request};
use std::borrow;

const DEPTH: usize = 128;

#[derive(Clone, Debug)]
enum Tree {
    Word(&'static str),
    Number(String),
    Text(String),
    List(Vec<Tree>),
    Map(Vec<(String, Tree)>),
}

struct Rules<'a> {
    text: &'a [u8],
    at: usize,
}

impl Rules<'_> {
    fn peek(&self) -> Option<u8> {
        self.text.get(self.at).copied()
    }

    fn take(&mut self, byte: u8) -> Option<u8> {
        let byte = self.peek().filter(|next| *next == byte)?;
        self.at += 1;
        Some(byte)
    }

    fn blank(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t' | b'\n' | b'\r')) {
            self.at += 1;
        }
    }

    fn whole(text: &[u8]) -> Option<Tree> {
        str::from_utf8(text).ok()?;
        let mut rules = Rules { text, at: 0 };
        let tree = rules.value(0)?;
        (rules.at == text.len()).then_some(tree)
    }

    fn value(&mut self, depth: usize) -> Option<Tree> {
        self.blank();
        let tree = match self.peek()? {
            b'"' => Tree::Text(self.string()?),
            b'-' | b'0'..=b'9' => Tree::Number(self.number()?),
            b'[' => {
                self.at += 1;
                Tree::List(self.many(b']', depth, |rules| rules.value(depth + 1))?)
            }
            b'{' => {
                self.at += 1;
                Tree::Map(self.many(b'}', depth, |rules| {
                    rules.blank();
                    let key = rules.string()?;
                    rules.blank();
                    rules.take(b':')?;
                    Some((key, rules.value(depth + 1)?))
                })?)
            }
            _ => {
                let words = ["true", "false", "null"];
                let rest = &self.text[self.at..];
                let word = words
                    .iter()
                    .find(|word| rest.starts_with(word.as_bytes()))?;
                self.at += word.len();
                Tree::Word(word)
            }
        };
        self.blank();
        Some(tree)
    }

    fn many<T>(
        &mut self,
        end: u8,
        depth: usize,
        mut item: impl FnMut(&mut Self) -> Option<T>,
    ) -> Option<Vec<T>> {
        if depth == DEPTH {
            return None;
        }
        let mut items = Vec::new();
        self.blank();
        if self.take(end).is_some() {
            return Some(items);
        }
        loop {
            items.push(item(self)?);
            self.blank();
            if self.take(end).is_some() {
                return Some(items);
            }
            self.take(b',')?;
        }
    }

    fn digits(&mut self) -> Option<usize> {
        let from = self.at;
        while matches!(self.peek(), Some(b'0'..=b'9')) {
            self.at += 1;
        }
        (self.at != from).then_some(self.at - from)
    }

    fn number(&mut self) -> Option<String> {
        let from = self.at;
        let _ = self.take(b'-');
        if self.take(b'0').is_none() {
            self.digits()?;
        }
        if self.take(b'.').is_some() {
            self.digits()?;
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            self.at += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.at += 1;
            }
            self.digits()?;
        }
        Some(String::from_utf8_lossy(&self.text[from..self.at]).into_owned())
    }

    fn unit(&mut self) -> Option<u32> {
        let digits = self.text.get(self.at..self.at + 4)?;
        if !digits.iter().all(u8::is_ascii_hexdigit) {
            return None;
        }
        self.at += 4;
        u32::from_str_radix(str::from_utf8(digits).ok()?, 16).ok()
    }

    fn string(&mut self) -> Option<String> {
        self.take(b'"')?;
        let mut out = Vec::new();
        loop {
            let byte = self.peek()?;
            self.at += 1;
            match byte {
                b'"' => return String::from_utf8(out).ok(),
                0..=31 => return None,
                b'\\' => {
                    let tag = self.peek()?;
                    self.at += 1;
                    let code = match tag {
                        b'"' | b'\\' | b'/' => tag as char,
                        b'b' => '\u{8}',
                        b'f' => '\u{c}',
                        b'n' => '\n',
                        b'r' => '\r',
                        b't' => '\t',
                        b'u' => {
                            let high = self.unit()?;
                            if (0xd800..0xdc00).contains(&high) {
                                self.take(b'\\')?;
                                self.take(b'u')?;
                                let low = self.unit()?;
                                if !(0xdc00..0xe000).contains(&low) {
                                    return None;
                                }
                                char::from_u32(0x10000 + ((high - 0xd800) << 10) + low - 0xdc00)?
                            } else {
                                char::from_u32(high)?
                            }
                        }
                        _ => return None,
                    };
                    out.extend(code.to_string().bytes());
                }
                byte => out.push(byte),
            }
        }
    }
}

#[derive(sark::Decode, Debug, PartialEq)]
struct Row<'a> {
    id: u32,
    name: borrow::Cow<'a, str>,
    #[json(default)]
    small: i8,
    real: Option<f64>,
    is_on: Option<bool>,
    list: Option<Vec<i16>>,
    pair: Option<(u8, String)>,
    #[json(name = "a longer name of a member")]
    deep: Option<Box<Row<'a>>>,
    kind: Option<Kind>,
}

#[derive(sark::Decode, Debug, PartialEq)]
#[json(tag = "type", case = "snake_case", strict)]
enum Kind {
    One {
        n: u64,
    },
    OtherKind {
        text: String,
        next: Option<Box<Kind>>,
    },
}

type Member<'t> = Option<&'t Tree>;

fn members<'t>(map: &'t [(String, Tree)], names: &[&str]) -> Option<Vec<Member<'t>>> {
    let one = |name: &&str| {
        let mut found = map.iter().filter(|(key, _)| key == name);
        let first = found.next().map(|(_, value)| value);
        found.next().is_none().then_some(first)
    };
    names.iter().map(one).collect()
}

fn whole<T: std::str::FromStr>(tree: &Tree) -> Option<T> {
    match tree {
        Tree::Number(text) => text.parse().ok(),
        _ => None,
    }
}

fn string(tree: &Tree) -> Option<String> {
    match tree {
        Tree::Text(text) => Some(text.clone()),
        _ => None,
    }
}

fn some<T>(tree: Member<'_>, read: impl Fn(&Tree) -> Option<T>) -> Option<Option<T>> {
    match tree {
        None | Some(Tree::Word("null")) => Some(None),
        Some(tree) => read(tree).map(Some),
    }
}

const NAMES: [&str; 9] = [
    "id",
    "name",
    "small",
    "real",
    "is_on",
    "list",
    "pair",
    "a longer name of a member",
    "kind",
];

fn row(tree: &Tree) -> Option<Row<'static>> {
    let Tree::Map(map) = tree else {
        return None;
    };
    let found = members(map, &NAMES)?;
    let [id, name, small, real, is_on, list, pair, deep, kind] = found[..] else {
        return None;
    };
    Some(Row {
        id: whole(id?)?,
        name: string(name?)?.into(),
        small: small.map_or(Some(0), whole)?,
        real: some(real, |tree| match tree {
            Tree::Number(text) => text.parse().ok().filter(|real: &f64| real.is_finite()),
            _ => None,
        })?,
        is_on: some(is_on, |tree| match tree {
            Tree::Word("true") => Some(true),
            Tree::Word("false") => Some(false),
            _ => None,
        })?,
        list: some(list, |tree| match tree {
            Tree::List(list) => list.iter().map(whole).collect(),
            _ => None,
        })?,
        pair: some(pair, |tree| match tree {
            Tree::List(list) => match &list[..] {
                [one, two] => Some((whole(one)?, string(two)?)),
                _ => None,
            },
            _ => None,
        })?,
        deep: some(deep, |tree| row(tree).map(Box::new))?,
        kind: some(kind, variant)?,
    })
}

fn variant(tree: &Tree) -> Option<Kind> {
    let Tree::Map(map) = tree else {
        return None;
    };
    let kind = string(members(map, &["type"])?[0]?)?;
    let is_known = |names: &[&str]| map.iter().all(|(key, _)| names.contains(&&**key));
    match &*kind {
        "one" if is_known(&["type", "n"]) => Some(Kind::One {
            n: whole(members(map, &["n"])?[0]?)?,
        }),
        "other_kind" if is_known(&["type", "text", "next"]) => {
            let found = members(map, &["text", "next"])?;
            Some(Kind::OtherKind {
                text: string(found[0]?)?,
                next: some(found[1], |tree| variant(tree).map(Box::new))?,
            })
        }
        _ => None,
    }
}

struct Author(dope_test::Dice);

impl Author {
    fn blank(&mut self) -> &'static str {
        if self.0.roll(8) == 0 {
            self.0
                .pick(&[" ", "\n", "\t \r\n", "                       "])
        } else {
            ""
        }
    }

    fn text(&mut self) -> String {
        let count = [0, 1, 2, 5][self.0.roll(4)];
        let parts = (0..count).map(|_| {
            self.0.pick(&[
                "x", "type", "one", "}{][", ",:", "é", "🚀", r"\u0065", r"\ud83d\ude80", r"\\", r#"\""#, r"\n", r"\/", r"\u0000",
                " a longer run of plain letters that goes on and on over the border of a block of sixty-four bytes",
            ])
        });
        let text = parts.collect::<String>();
        let odd = [
            r"\ud83d",
            r"\udc00",
            r"\ud83d\u0041",
            r"\x",
            r"\u12g4",
            "\t",
            "\\",
        ];
        let odd = if self.0.roll(40) == 0 {
            self.0.pick(&odd)
        } else {
            ""
        };
        format!("\"{text}{odd}\"")
    }

    fn number(&mut self) -> &'static str {
        let good = [
            "0",
            "-0",
            "7",
            "-1",
            "127",
            "-129",
            "255",
            "256",
            "32767",
            "32768",
            "4294967295",
            "4294967296",
            "18446744073709551615",
            "18446744073709551616",
            "123456789012345678901234567890",
            "1.5",
            "-0.0",
            "1e3",
            "1E+400",
            "-1e400",
            "1e-400",
            "0.1e-7",
            "9007199254740993",
            "0.30000000000000004",
            "123456789012345678.5e-3",
            "0.00000000000000000000001",
            "1e00000000000000000001",
        ];
        let bad = [
            "01", "-01", "00", "1.", ".5", "-", "+1", "1e", "1e+", "0x1", "1_0", "12a", "NaN",
            "Infinity", "-.1", "1.e1", "٣",
        ];
        let is_odd = self.0.roll(30) == 0;
        self.0.pick(if is_odd { &bad } else { &good })
    }

    fn any(&mut self, depth: usize) -> String {
        let text = match self.0.roll(if depth == 0 { 6 } else { 10 }) {
            0 | 1 => self.number().into(),
            2 => self.0.pick(&["true", "false", "null"]).into(),
            3 | 4 => self.text(),
            5 if self.0.roll(8) == 0 => self
                .0
                .pick(&["nul", "True", "truex", "undefined", "'a'", "", "]", "}"])
                .into(),
            6 | 7 => self.map(depth - 1, &[]),
            _ if depth == 0 => "null".into(),
            _ => {
                let items: Vec<_> = (0..self.0.roll(4)).map(|_| self.any(depth - 1)).collect();
                format!("[{}{}]", self.blank(), items.join(","))
            }
        };
        format!("{}{text}{}", self.blank(), self.blank())
    }

    fn map(&mut self, depth: usize, own: &[&str]) -> String {
        let mut pairs: Vec<String> = Vec::new();
        for name in own {
            if self.0.roll(14) == 0 {
                continue;
            }
            let value = if self.0.roll(12) == 0 {
                self.any(depth)
            } else {
                self.fits(name, depth)
            };
            let key = if self.0.roll(15) == 0 {
                name.replacen(['i', 't'], r"\u0069", 1)
            } else {
                (*name).into()
            };
            pairs.push(format!("{}\"{key}\"{}:{value}", self.blank(), self.blank()));
        }
        for _ in 0..[0, 0, 1, 4][self.0.roll(4)] {
            let key = match self.0.roll(3) {
                0 => self.text(),
                _ => format!(
                    "\"{}\"",
                    self.0.pick(&[
                        "ie",
                        "mane",
                        "Id",
                        "",
                        "id",
                        "typo",
                        "nn",
                        "a longer name of a membes",
                        "user_id"
                    ])
                ),
            };
            pairs.push(format!(
                "{}{key}{}:{}",
                self.blank(),
                self.blank(),
                self.any(depth)
            ));
        }
        for _ in 0..[0, 0, 1, 9][self.0.roll(4)] {
            if pairs.len() > 1 {
                let [a, b] = [self.0.roll(pairs.len()), self.0.roll(pairs.len())];
                pairs.swap(a, b);
            }
        }
        format!("{{{}{}}}", self.blank(), pairs.join(","))
    }

    fn fits(&mut self, name: &str, depth: usize) -> String {
        match name {
            "id" | "small" | "n" => self.0.pick(&["7", "0", "-0", "127", "-5"]).into(),
            "real" => self.number().into(),
            "is_on" => self.0.pick(&["true", "false", "null"]).into(),
            "name" | "text" => self.text(),
            "list" => format!("[{}]", ["1", "-3", "42"][..self.0.roll(4)].join(",")),
            "pair" => format!("[{},{}]", self.number(), self.text()),
            "type" => self
                .0
                .pick(&["\"one\"", "\"other_kind\"", r#""on\u0065""#, "\"else\""])
                .into(),
            _ if depth == 0 => "null".into(),
            "kind" | "next" => {
                let own: &[&str] = if self.0.roll(2) == 0 {
                    &["type", "n"]
                } else {
                    &["type", "text", "next"]
                };
                self.map(depth - 1, own)
            }
            _ => self.row(depth - 1),
        }
    }

    fn row(&mut self, depth: usize) -> String {
        let count = 2 + self.0.roll(8);
        self.map(depth, &NAMES[..count])
    }
}

fn same(text: &[u8], seen: &mut [usize; 3]) {
    let from = text.escape_ascii();
    let tree = Rules::whole(text);
    let ours = json::Reader::parse::<Row<'_>, _>(text);
    let want = tree.as_ref().and_then(row);
    match (&ours, &want, &tree) {
        (Ok(ours), Some(want), _) => {
            seen[0] += 1;
            assert_eq!(ours, want, "{from}");
            assert_eq!(format!("{ours:?}"), format!("{want:?}"), "{from}");
        }
        (Err(error), None, tree) => {
            seen[1 + usize::from(tree.is_none())] += 1;
            assert_eq!(error.cause.is_broken(), tree.is_none(), "{error} {from}");
        }
        _ => panic!("{ours:?}\n{want:?}\n{from}"),
    }
    let document = json::Reader::parse::<json::Document, _>(text);
    match (document, &tree) {
        (Err(error), None) => assert!(error.cause.is_broken(), "{error} {from}"),
        (Err(error), Some(_)) => assert_eq!(error.cause, request::Invalid::Range, "{from}"),
        (Ok(_), Some(_)) => {}
        (Ok(_), None) => panic!("taken: {from}"),
    }
}

const ROUNDS: usize = 20_000;

#[test]
fn bodies() {
    let mut author = Author(dope_test::Dice(0x9e37_79b9_7f4a_7c15));
    let mut seen = [0; 3];
    for _ in 0..ROUNDS {
        let mut text =
            format!("{}{}{}", author.blank(), author.row(3), author.blank()).into_bytes();
        same(&text, &mut seen);
        let at = author.0.roll(text.len());
        match author.0.roll(5) {
            0 => text[at] = b"\"\\{}[],:0 -e.\n"[author.0.roll(14)],
            1 => {
                text.remove(at);
            }
            2 => text.insert(at, text[at]),
            3 => text[at] = author.0.roll(256) as u8,
            _ => text.truncate(at),
        }
        same(&text, &mut seen);
    }
    assert!(seen.iter().all(|count| *count > ROUNDS / 20), "{seen:?}");
}

#[test]
fn depths() {
    let mut seen = [0; 3];
    for depth in 120..136 {
        for (open, close) in [("[", "]"), ("{\"a\":", "}"), ("[{\"id\":", "}]")] {
            let count = depth / open.matches(['[', '{']).count();
            let deep = format!("{}1{}", open.repeat(count), close.repeat(count));
            same(deep.as_bytes(), &mut seen);
            let wrapped = format!(r#"{{"x":{deep},"id":1,"name":""}}"#);
            same(wrapped.as_bytes(), &mut seen);
            if depth == DEPTH && open == "[" {
                let Err(error) = json::Reader::parse::<Row<'_>, _>(wrapped.as_bytes()) else {
                    panic!("{depth} lists");
                };
                assert_eq!(error.cause, request::Invalid::Depth);
            }
            same(
                format!("{{\"id\":1,\"name\":\"\",\"x\":{deep}}}").as_bytes(),
                &mut seen,
            );
        }
        let own = "{\"id\":1,\"name\":\"\",\"a longer name of a member\":";
        let deep = format!("{}null{}", own.repeat(depth), "}".repeat(depth));
        same(deep.as_bytes(), &mut seen);
    }
    assert!(seen.iter().all(|count| *count != 0), "{seen:?}");
}

#[test]
fn hostile() {
    #[derive(sark::Decode, Debug)]
    struct Few {
        x: u32,
    }
    #[derive(sark::Decode, Debug)]
    struct Text<'a> {
        x: borrow::Cow<'a, str>,
    }
    let deep = |open: &str, middle: &str, close: &str, count: usize| {
        [open.repeat(count), middle.into(), close.repeat(count)].concat()
    };
    let texts = [
        (false, "[".repeat(1_000_000)),
        (false, "{".repeat(1_000_000)),
        (false, "{\"a\":".repeat(200_000)),
        (false, deep("[", "", "]", 100_000)),
        (false, deep("{\"a\":", "1", "}", 50_000)),
        (false, deep("[[],", "0", "]", 50_000)),
        (false, format!("\"{}\"", "\\".repeat(1_000_001))),
        (true, format!("\"{}\"", "\\".repeat(1_000_000))),
        (false, format!("\"{}", "\\\"".repeat(500_000))),
        (true, "9".repeat(1_000_000)),
        (true, format!("1e{}", "9".repeat(500_000))),
        (true, format!("-0.{}", "0".repeat(1_000_000))),
        (false, format!("[{}", "0,".repeat(500_000))),
        (true, format!("[{}]", " ".repeat(1_000_000))),
        (true, format!("[{}0]", "\"\\u0041\",".repeat(100_000))),
        (false, format!("\"{}\"", "\\ud83d".repeat(150_000))),
        (false, "\u{feff}{}".into()),
    ];
    for (is_right, text) in &texts {
        use std::time::{Duration, Instant};
        let start = Instant::now();
        let _ = json::Reader::parse::<json::Document, _>(text.as_bytes());
        for text in [
            format!("{{\"skip\":{text},\"x\":1}}"),
            format!("{{\"x\":1,\"skip\":{text}}}"),
        ] {
            let few = json::Reader::parse::<Few, _>(text.as_bytes());
            assert_eq!(
                few.ok().map(|few| few.x),
                is_right.then_some(1),
                "{:?}",
                &text[..30]
            );
        }
        let own = format!("{{\"x\":{text}}}");
        assert!(json::Reader::parse::<Few, _>(own.as_bytes()).is_err());
        let _ = json::Reader::parse::<Text<'_>, _>(own.as_bytes()).map(|text| text.x);
        let spent = start.elapsed();
        assert!(
            spent < Duration::from_secs(60),
            "{:?} {spent:?}",
            &text[..20.min(text.len())]
        );
    }
    let many: String = (0..100_000).map(|n| format!("\"k{n}\":{n},")).collect();
    let few = json::Reader::parse::<Few, _>(format!("{{{many}\"x\":7}}").as_bytes());
    assert_eq!(few.expect("many members").x, 7);
}

fn token(input: &mut &str) -> String {
    let text = input.trim_start();
    let mut chars = text.chars();
    let Some(first) = chars.next() else {
        return String::new();
    };
    let value = match first {
        '"' => {
            while let Some(ch) = chars.next() {
                match ch {
                    '"' => break,
                    '\\' => {
                        chars.next().expect("escape");
                    }
                    _ => {}
                }
            }
            let word = &text[..text.len() - chars.as_str().len()];
            format!(
                "{:?}",
                json::Reader::parse::<String, _>(word.as_bytes()).expect("string")
            )
        }
        '-' | '0'..='9' => {
            let end = text
                .find([',', '}', ']', ' ', '\t', '\n', '\r'])
                .unwrap_or(text.len());
            let word = &text[..end];
            chars = text[end..].chars();
            match word.parse::<i64>() {
                Ok(n) => n.to_string(),
                _ => word.parse::<f64>().expect("number").to_string(),
            }
        }
        ch => ch.to_string(),
    };
    *input = chars.as_str();
    value
}

/// a document is written as it stood, sign by sign
fn tokens(mut text: &str) {
    let doc: json::Document = json::Reader::parse(text.as_bytes()).expect("document");
    use crate::common::Text as _;
    let output = doc.write();
    let mut rest = output.as_str();
    while !text.is_empty() {
        assert_eq!(token(&mut text), token(&mut rest));
    }
    assert!(rest.is_empty());
}

#[test]
fn grammar() {
    let mut seen = [0; 3];
    let good = " \t\r\n{\"α\": [true, false,null,0,-0,-1.5e+2,2E-3,1e400,{},[],\"\\b\\f\\n\\r\\t\\\\\\/\\\"\\u0000\\uD834\\udd1e\"]}";
    for text in [
        good,
        r#"{"Name":1,"name":2,"":3,"0":"\u0000","$ref":null,"Name":4,"\u0022":"\u005c","\u0061":"\/"}"#,
        r#"[-9007199254740991,9007199254740991,-9223372036854775808,9223372036854775807,0.1,-0.0,1e-7,2]"#,
        r#"[-9223372036854775809,9223372036854775808,5e-324,1.7976931348623157e308]"#,
        r#"[-0.25,0.000000000000000001,-0.0000000000000000001,900719925474099.2,900719925474099.3]"#,
    ] {
        tokens(text);
        let wrapped = format!(r#"{{"x":{text},"id":1,"name":""}}"#);
        same(wrapped.as_bytes(), &mut seen);
    }
    let mut bads = good.len();
    for end in 0..good.len() {
        same(&good.as_bytes()[..end], &mut seen);
    }
    same(good.as_bytes(), &mut seen);
    for bad in [
        "",
        "+1",
        "1.",
        ".5",
        "--1",
        "-",
        "01",
        "-01",
        "1.e1",
        "1e",
        "1E+",
        "0x0",
        "NaN",
        "Infinity",
        "TRUE",
        "False",
        "nil",
        "nullx",
        "true false",
        "1\u{b}",
        "[,]",
        "[1,]",
        "[,1]",
        "[1 2]",
        "{x:0}",
        "{\"x\" 1}",
        "{\"x\":}",
        "{\"y\":0,}",
        r#""\x00""#,
        r#""\ud800""#,
        r#""\udfff""#,
        r#""\uD800\uD800""#,
        r#""\u12X4""#,
    ] {
        bads += 1;
        let text = format!(r#"{{"x":{bad},"id":1,"name":""}}"#);
        same(text.as_bytes(), &mut seen);
    }
    for bad in [b"{}\0".as_slice(), b"\xef\xbb\xbf{}\0"] {
        same(bad, &mut seen);
    }
    for byte in 0..32 {
        let bad = [b'"', byte, b'"'];
        same(&bad, &mut seen);
        assert!(json::Reader::parse::<String, _>(&bad).is_err());
    }
    for bad in [
        b"\"\x80\"".as_slice(),
        b"\"\xc0\xaf\"",
        b"\"\xed\xa0\x80\"",
        b"\"\xf4\x90\x80\x80\"",
    ] {
        same(bad, &mut seen);
        for error in [
            json::Reader::parse::<String, _>(bad).err(),
            json::Reader::parse::<json::Document, _>(bad).err(),
        ] {
            assert_eq!(error.expect("invalid").cause, request::Invalid::Utf8);
        }
    }
    assert_eq!(seen, [5, 1, bads + 2 + 32 + 4]);
}
