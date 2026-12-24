pub mod common;

use crate::common::desk;
use sark::{json, press};

struct Site {
    desk: desk::Desk,
    count: usize,
}

impl Site {
    fn new() -> Self {
        Self {
            desk: desk::Desk::new(0),
            count: 0,
        }
    }

    fn ask(&mut self, value: &impl sark::Encode, takes: &[u8]) -> (String, Vec<u8>) {
        use sark::reply::More;
        let sent = self.desk.out(desk::Desk::takes(takes)).json(value);
        let text = More::from(sent).text.expect("text");
        let mut parts = text.as_ref().splitn(6, |byte| *byte == b'|');
        let coding = str::from_utf8(parts.nth(2).expect("coding")).expect("name");
        (coding.to_owned(), parts.nth(2).expect("body").to_vec())
    }

    fn same(&mut self, value: &impl sark::Encode) -> usize {
        let plain = common::Text::write(value);
        let (coding, body) = self.ask(value, b"gzip, br");
        use dope_test::Brotli;
        use sark::reply::Offer;
        let text = match coding.as_str() {
            "br" => Brotli::new(&body).text().expect("a stream"),
            "gzip" => press::Press::unpack(&body, 1 << 24).expect("a text"),
            _ => body.clone(),
        };
        assert_eq!(coding == "identity", plain.len() < Offer::LEAST);
        assert!(value.least() <= plain.len());
        assert_eq!(text, plain.as_bytes());
        self.count += usize::from(coding == "br");
        body.len()
    }
}

fn text(dice: &mut dope_test::Dice) -> String {
    const WORDS: [&str; 14] = [
        "",
        "a",
        "bc",
        "def",
        "sale",
        "eco\n",
        "12:34",
        "wire\"less",
        "[X",
        "heavy-duty",
        "\u{e9}t\u{e9}",
        "a text of more than sixteen bytes",
        "a text of more than sixteen lines",
        "\0\u{1f680}",
    ];
    let count = dice.pick(&[0, 1, 1, 1, 1, 2, 3]);
    (0..count).map(|_word| dice.pick(&WORDS)).collect()
}

fn number(dice: &mut dope_test::Dice) -> u64 {
    let most = dice.pick(&[10, 100, 1000, 100_000, 1 << 24, u64::MAX]);
    dice.word() % most
}

#[derive(sark::Encode)]
struct Inner {
    score: i64,
    votes: Option<u32>,
}

#[derive(sark::Encode)]
struct Row {
    id: u64,
    name: String,
    active: bool,
    price: f64,
    tags: Vec<String>,
    inner: Inner,
    sums: Vec<i32>,
    #[json(omit)]
    note: Option<String>,
    big: u128,
}

impl Row {
    fn new(dice: &mut dope_test::Dice) -> Self {
        Self {
            id: number(dice),
            name: text(dice),
            active: dice.roll(3) != 0,
            price: dice.roll(100_000) as f64 / 100.0,
            tags: (0..dice.roll(5)).map(|_| text(dice)).collect(),
            inner: Inner {
                score: number(dice) as i64,
                votes: (dice.roll(2) == 0).then(|| dice.roll(5000) as u32),
            },
            sums: (0..dice.roll(4))
                .map(|_| dice.roll(2000) as i32 - 1000)
                .collect(),
            note: (dice.roll(3) == 0).then(|| text(dice)),
            big: u128::from(number(dice)) << dice.roll(64),
        }
    }
}

#[test]
fn rows() {
    let mut site = Site::new();
    let mut dice = dope_test::Dice(7);
    for round in 0..400 {
        let count = 12 + dice.roll(if round % 50 == 0 { 250 } else { 40 });
        let mut rows: Vec<Row> = (0..count).map(|_| Row::new(&mut dice)).collect();
        if round % 2 == 0 {
            for row in &mut rows {
                row.note = None;
                row.tags.truncate(1);
            }
        }
        site.same(&rows);
    }
    assert!(site.count > 100, "{}", site.count);
}

#[test]
fn sizes() {
    let mut site = Site::new();
    let rows: Vec<(u32, &str)> = (0..200)
        .map(|n| (n * 7, ["one", "two", "three"][n as usize % 3]))
        .collect();
    let plain = common::Text::write(&rows);
    for _ in 0..40 {
        assert!(site.same(&rows) * 3 < plain.len());
    }
    let (coding, body) = site.ask(&rows, b"gzip");
    assert_eq!(coding, "gzip");
    assert_eq!(press::Press::unpack(&body, 1 << 20), Ok(plain.into_bytes()));
    assert_eq!(site.ask(&rows, b"gzip, br;q=0.5").0, "gzip");
}

#[test]
fn few() {
    let mut site = Site::new();
    for _ in 0..3 {
        assert_eq!(site.ask(&vec!["ab"; 100], b"gzip, br").0, "identity");
        assert_eq!(site.ask(&vec!["\"\""; 230], b"gzip, br").0, "br");
        assert_eq!(
            site.ask(&vec![1u32; 20], b"gzip, br"),
            (
                "identity".to_owned(),
                b"[1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]".to_vec()
            )
        );
    }
}

#[test]
fn long() {
    let mut site = Site::new();
    let mut dice = dope_test::Dice(3);
    for (size, count) in [(2000, 1), (40_000, 2), (60_000, 3), (90_000, 3)] {
        let text: String = (0..size)
            .map(|_| char::from(b' ' + dice.roll(95) as u8))
            .collect();
        site.same(&vec![text.as_str()]);
        assert_eq!(site.count, count);
    }
    let numbers: Vec<u32> = (0..6000).map(|n| n * 13).collect();
    site.same(&numbers);
    let numbers: Vec<u32> = (0..9000).map(|n| n * 13).collect();
    assert_eq!(site.ask(&numbers, b"gzip, br").0, "gzip");
}

/// a text goes over the window in the middle of what is said at once
#[test]
fn border() {
    #[derive(sark::Encode)]
    struct Pair {
        a: u32,
        b: String,
    }
    let mut site = Site::new();
    for size in (65_490..65_530).chain([65_600, 100_000]) {
        let b = "x".repeat(size);
        site.same(&Pair { a: 1, b });
    }
    let mut dice = dope_test::Dice(5);
    for count in (200..1600).step_by(50) {
        let rows: Vec<Row> = (0..count).map(|_| Row::new(&mut dice)).collect();
        site.same(&rows);
    }
}

#[test]
fn words() {
    const HEADS: [&str; 6] = ["Alpha", "Prime", "Smart", "겨울에는", "\u{e9}t\u{e9}", "x"];
    const TAILS: [&str; 5] = ["Gear", "Widget", "Gadget\"s", "항구가", "a-b"];
    let mut site = Site::new();
    let mut dice = dope_test::Dice(11);
    for count in [100, 300, 900] {
        let names: Vec<String> = (0..count)
            .map(|n| {
                let (head, tail) = (dice.pick(&HEADS), dice.pick(&TAILS));
                format!("{head} {tail} {n}")
            })
            .collect();
        let size = site.same(&names);
        assert!(size < site.ask(&names, b"gzip").1.len());
    }
    let long = "x".repeat(3000);
    for text in ["ab ".repeat(900), format!("ab {long} ab {long}y ab {long}")] {
        assert!(site.same(&vec![text.as_str(), "ab", text.as_str()]) < 500);
    }
    assert_eq!(site.count, 5);
}

#[test]
fn documents() {
    use sark::json::{Document, Reader};
    let mut site = Site::new();
    let text = format!(
        "[{}]",
        vec!["{\"a\":[1,2.5,\"x\"],\"b\":null}"; 100].join(",")
    );
    let Ok(document): Result<Document, _> = Reader::parse(text.as_bytes()) else {
        panic!("json")
    };
    for _ in 0..3 {
        let (coding, body) = site.ask(&document, b"gzip, br");
        assert_eq!(coding, "gzip");
        assert_eq!(
            press::Press::unpack(&body, 1 << 20),
            Ok(text.clone().into_bytes())
        );
    }
    #[derive(sark::Encode)]
    struct Around {
        id: u32,
        document: Document,
        names: Vec<String>,
    }
    for (count, names, coding) in [(3, 2, "identity"), (3, 200, "gzip"), (300, 2, "gzip")] {
        let text = format!("[{}]", vec!["{\"a\\n\":[1,\"x\"]}"; count].join(","));
        let Ok(document) = Reader::parse(text.as_bytes()) else {
            panic!("json")
        };
        let around = Around {
            id: 7,
            document,
            names: vec!["ab".into(); names],
        };
        assert_eq!(site.ask(&around, b"gzip, br").0, coding);
        site.same(&around);
    }
}

#[test]
fn alone() {
    let mine: Vec<(u32, u64)> = (0..400).map(|n| (n, u64::from(n) * 77)).collect();
    let mut site = Site::new();
    let first = site.ask(&mine, b"gzip, br");
    assert_eq!(first.0, "br");
    let mut dice = dope_test::Dice(5);
    for _ in 0..40 {
        let other: Vec<(u32, u64)> = (0..400).map(|_| (9, 1 << dice.roll(60))).collect();
        site.ask(&other, b"gzip, br");
        assert_eq!(site.ask(&mine, b"gzip, br"), first);
    }
}

#[test]
fn single() {
    let mut site = Site::new();
    for byte in 0..128 {
        let one = char::from(byte).to_string();
        let texts: Vec<&str> = (0..400)
            .map(|n| [one.as_str(), "ab", "7", one.as_str(), "", "abc"][n * n % 6])
            .collect();
        site.same(&texts);
    }
}

#[test]
fn wild() {
    let mut site = Site::new();
    let mut dice = dope_test::Dice(13);
    let mut stored = 0;
    for _ in 0..300 {
        let mut text = String::new();
        while text.len() < 1020 {
            text.push(match dice.roll(3) {
                0 => char::from_u32(0x80 + dice.roll(0x780) as u32).expect("letter"),
                _ => char::from(b'#' + dice.roll(92) as u8),
            });
        }
        text = text.replace('\\', "~");
        let size = site.same(&vec![text.as_str()]);
        assert!(size <= text.len() + 8);
        stored += usize::from(size == text.len() + 8);
    }
    assert!(stored > 20, "{stored}");
}

#[test]
fn far() {
    let mut site = Site::new();
    let mut dice = dope_test::Dice(17);
    let names: Vec<String> = (0..200).map(|n| format!("{:x}", n * 7_654_321)).collect();
    for count in (400..4400).step_by(100) {
        let some: Vec<&str> = (0..count).map(|_| names[dice.roll(200)].as_str()).collect();
        site.same(&some);
    }
    assert_eq!(site.count, 40);
}

struct Raw(usize);

impl sark::Encode for Raw {
    fn encode(&self, out: &mut json::Writer<'_>) {
        for _ in 0..self.0 {
            out.raw("ab");
        }
        out.run(["zz"; 600]);
    }
}

#[test]
fn stale() {
    let mut site = Site::new();
    for size in [16_000, 0, 16_320, 0] {
        site.same(&Raw(size));
    }
    for size in [16_383, 16_384, 40_000, 2] {
        let lists = vec![vec!["ab"; 4]; size];
        site.ask(&lists, b"gzip, br");
        site.same(&vec![vec!["ab"; 3]; 300]);
    }
}

#[test]
fn behind() {
    let names: Vec<String> = (0..80).map(|n| format!("name {}", n * 37 % 101)).collect();
    let short: Vec<&str> = (0..300)
        .map(|n| names[(n * 7 + n / 9) % 80].as_str())
        .collect();
    let ways = [&b"gzip, br"[..], b"gzip", b"gzip;q=0, br, identity;q=0"];
    let want = ways.map(|takes| Site::new().ask(&short, takes));
    let mut site = Site::new();
    for size in [70_000, 9_000, 1_500, 90_000] {
        for (word, takes) in [
            ("x", &b"br, identity;q=0"[..]),
            ("a longer word than that\"", b"gzip, br"),
            ("", b"br"),
        ] {
            let filler = word.repeat(size / 9_000);
            let mut long: Vec<&str> = names.iter().map(String::as_str).collect();
            long.resize(size, &filler);
            site.ask(&long, takes);
            for (takes, want) in ways.iter().zip(&want) {
                assert_eq!(site.ask(&short, takes), *want, "{size} {word}");
            }
            site.ask(&vec![filler.as_str(); 3], takes);
            site.same(&short);
        }
    }
}

#[test]
fn kept() {
    let mut site = Site::new();
    let texts: Vec<String> = (0..300).map(|n| format!("text {n}\"")).collect();
    for size in [200, 300, 201, 299] {
        for turn in 0..30 {
            let some: Vec<&str> = (0..size)
                .map(|n| texts[n * 7 % (20 + turn)].as_str())
                .collect();
            site.same(&some);
        }
    }
}
