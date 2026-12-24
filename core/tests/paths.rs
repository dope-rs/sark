use sark::{
    head,
    pack::{self, rows},
    reply, request,
};
use std::{marker, num, ops};

const LETTERS: &[u8] = b"aeiost0127bcdflmn/-._~!$&'()*+,;=:@XZABGQ/////aa";

fn code(text: &[u8]) -> Vec<u8> {
    let (code, bits) = pack::Huffman::code::<256>(text).expect("short");
    let mut code = code[..bits.div_ceil(8)].to_vec();
    if bits % 8 != 0 {
        code[bits / 8] |= 0xff >> (bits % 8);
    }
    code
}

fn plain(code: &[u8]) -> Option<Vec<u8>> {
    use sark::pack::Coded;
    let mut out = vec![0; pack::Huffman::room(code.len())];
    let (count, _) = pack::Huffman::decode(Coded::new(code), 0, &mut out)?.expect("room");
    out.truncate(count);
    Some(out)
}

struct Look {
    rows: Box<rows::Rows>,
    text: rows::Pad,
    query: rows::Pad,
    found: usize,
    parts: usize,
}

struct Sheet {
    table: &'static head::Paths,
    fixed: Vec<&'static str>,
    fronts: Vec<&'static str>,
    near: Vec<&'static str>,
}

impl Sheet {
    fn new(fixed: Vec<&'static str>, fronts: Vec<&'static str>, reads: bool) -> Self {
        let mut table = Vec::new();
        for path in &fixed {
            table.push(head::Path::new(table.len() as u16, path, reads));
        }
        let all: Vec<&str> = fixed.iter().chain(&fronts).copied().collect();
        let is_alone = |front: &&&str| {
            let mut rests = all.iter().filter_map(|path| path.strip_prefix(**front));
            !rests.any(|rest| !rest.is_empty() && rest.bytes().all(|byte| byte.is_ascii_digit()))
        };
        let near: Vec<&'static str> = fronts.iter().filter(is_alone).copied().collect();
        for path in &fronts {
            let reads = reads && near.contains(path);
            table.push(head::Path::open(table.len() as u16, path, reads));
        }
        Self {
            table: Box::leak(Box::new(head::Paths::new(table.leak()))),
            fixed,
            fronts,
            near: if reads { near } else { Vec::new() },
        }
    }

    /// whose path it is and what number ends it
    fn find(&self, path: &[u8]) -> Option<(usize, i64)> {
        if let Some(at) = self.fixed.iter().position(|own| own.as_bytes() == path) {
            return Some((at, 0));
        }
        let fronts = self.fronts.iter().enumerate();
        let fronts = fronts.filter(|(_, front)| path.starts_with(front.as_bytes()));
        let (at, front) = fronts.max_by_key(|(_, front)| front.len())?;
        let part = &path[front.len()..];
        use std::str::from_utf8;
        if part.len() > 18 || !part.iter().all(u8::is_ascii_digit) || !self.near.contains(front) {
            return None;
        }
        Some((self.fixed.len() + at, from_utf8(part).ok()?.parse().ok()?))
    }
}

/// the value of `:path` that `rest` begins with, as a reader of blocks takes it
fn path<'b>(
    open: &mut rows::Open<'_, 'b>,
    rest: &'b [u8],
    paths: &'static head::Paths,
    text: &mut rows::Pad,
) -> Result<&'b [u8], rows::Fault> {
    let [code, from, tail] = rows::Part::short(rest).expect("a short code");
    if let Err(look) = open.near(code, from, paths) {
        open.path((look, code), paths, text)?;
    }
    Ok(tail)
}

impl Look {
    fn at(&mut self, sheet: &Sheet, code: &[u8], noise: &[u8]) {
        if code.len() > 126 {
            return;
        }
        let rest = [&[128 | code.len() as u8], code, noise].concat();
        self.text.cut(0);
        let mut tally = rows::Tally::default();
        let mut open = self.rows.open(&mut tally);
        open.add(&rows::Statics::TWO[1]);
        open.add(&rows::Statics::TWO[5]);
        let host = self
            .text
            .label(rows::Part::Plain(b":authority"))
            .expect("room");
        let host = self.text.row(host, rows::Part::Plain(b"a")).expect("room");
        open.add(&host);
        let tail = path(&mut open, &rest, sheet.table, &mut self.text);
        let read = tail.and_then(|tail| open.close(&mut self.text).map(|()| tail));
        let section = rows::Section::new(&self.rows, &self.text, &tally);
        let sound = read.and_then(|_tail| section.sound());
        let said = sound.map(|sound| match sound.route() {
            Some((_, head::Found::Known(path, part))) => Some((path.at.into(), part)),
            _ => None,
        });
        let ask = sound.and_then(|sound| sound.letters(&mut self.query));
        let Some(text) = plain(code) else {
            assert_eq!(ask.err(), Some(rows::Fault::Broken), "{code:x?}");
            return;
        };
        let cut = text
            .iter()
            .position(|byte| *byte == b'?')
            .unwrap_or(text.len());
        let ours = sheet.find(&text[..cut]);
        let shown = String::from_utf8_lossy(&text);
        assert_eq!(read, Ok(noise), "{shown}");
        self.found += 1;
        self.parts += usize::from(ours.is_some_and(|(at, _)| at >= sheet.fixed.len()));
        use sark::request::Target;
        match Target::parse(&text) {
            Some(target) => {
                let mut fronts = sheet.fronts.iter();
                let said = said.expect("a request");
                if said.is_some() || !fronts.any(|front| text.starts_with(front.as_bytes())) {
                    assert_eq!(said, ours, "{shown}");
                }
                assert_eq!(ask.expect("a request").target, target);
            }
            None => assert_eq!(ask.err(), Some(rows::Fault::Bad)),
        }
    }
}

fn paths(dice: &mut dope_test::Dice, count: usize) -> Vec<&'static str> {
    let mut all: Vec<&'static str> = Vec::new();
    while all.len() < count {
        let mut text = match all.len() {
            some @ 1.. if dice.roll(3) != 0 => all[dice.roll(some)].to_owned(),
            _ => String::new(),
        };
        text.truncate(dice.roll(text.len() + 1));
        if text.is_empty() {
            text.push('/');
        }
        for _ in 0..dice.roll([4, 9, 30][count % 3]) {
            text.push(LETTERS[dice.roll(LETTERS.len())] as char);
        }
        if text.len() < 60 && !all.contains(&text.as_str()) {
            all.push(text.leak());
        }
    }
    all
}

#[test]
fn found() {
    const ROUNDS: usize = 200;
    let mut dice = dope_test::Dice(0x1234_5678_9abc_def1);
    let mut look = Look {
        rows: Box::default(),
        text: rows::Pad::default(),
        query: rows::Pad::default(),
        found: 0,
        parts: 0,
    };
    for round in 0..ROUNDS {
        let count = 1 + dice.roll([3, 12, 60, 250][round % 4]);
        let all = paths(&mut dice, count);
        let (fixed, fronts) = all.split_at(all.len() - dice.roll(all.len()) / 3);
        let sheet = Sheet::new(fixed.to_vec(), fronts.to_vec(), round % 2 == 0);
        for path in &all {
            let path = path.as_bytes();
            let query: Vec<u8> = (0..dice.roll(40))
                .map(|_| 33 + dice.roll(94) as u8)
                .collect();
            let more = LETTERS[dice.roll(LETTERS.len())];
            let second = path.get(1).copied().unwrap_or(b'/');
            let rest = path.get(2..).unwrap_or_default();
            let figures: Vec<u8> = (0..[1, 1, 2, 3, 5, 9, 17, 18, 19, 20][dice.roll(10)])
                .map(|_| b"0123456789"[dice.roll(10)])
                .collect();
            for text in [
                path.to_vec(),
                [path, b"?"].concat(),
                [path, b"?", &query].concat(),
                [path, &[more]].concat(),
                [path, &figures].concat(),
                [path, &figures, b"?"].concat(),
                [path, &figures, b"?", &query].concat(),
                [path, &figures, &[more]].concat(),
                path[..path.len() - 1].to_vec(),
                [b"/", format!("%{second:02x}").as_bytes(), rest].concat(),
            ] {
                let code = code(&text);
                let noise: Vec<u8> = (0..dice.roll(3) * 11)
                    .map(|_| dice.roll(256) as u8)
                    .collect();
                look.at(&sheet, &code, &noise);
                for longer in [&[0xff][..], &[0xff; 4], &[0], &[more]] {
                    look.at(&sheet, &[&code, longer].concat(), &noise);
                }
                if code.is_empty() {
                    continue;
                }
                let mut wrong = code.clone();
                let bit = dice.roll(8 * wrong.len());
                wrong[bit / 8] ^= 1 << (bit % 8);
                look.at(&sheet, &wrong, &noise);
                wrong.copy_from_slice(&code);
                wrong[code.len() - 1] ^= 1;
                look.at(&sheet, &wrong, &noise);
                look.at(&sheet, &code[..code.len() - 1], &noise);
            }
        }
    }
    assert!(look.parts > 5 * ROUNDS, "{}", look.parts);
    assert!(look.found > 100 * ROUNDS, "{}", look.found);
}

struct Hand;

#[derive(Clone, Copy)]
struct Page<T>(marker::PhantomData<fn(T)>);

impl<'d> sark::App<'d> for Hand {
    type Host = ();
    type Work = ();
    type Held = head::Reads;
    type Around = ();

    fn route<V: sark::Visit<'d, Self>>(_: sark::Verb, _: head::Found<'_>, visit: V) -> V::Out {
        visit.miss(sark::Refusal::Missing)
    }

    fn whole<V: sark::Again<'d, Self>>(held: Self::Held, _: V) -> V::Out {
        match held {}
    }
}

impl<'d, H, T: for<'a> head::Fields<'a, Held = H> + Copy> sark::Page<'d, Hand> for Page<T> {
    const SHAPE: sark::Shape = sark::Shape::BLANK;
    const ROUTE: &'static str = "a page";
    const WAITS: bool = false;

    type Held = H;
    type Asks<'a> = T;

    fn call<'w, 'a, 'o, C: reply::Carrier>(
        self,
        (): &mut (),
        _: impl Into<Option<sark::Seat<'w, 'd, ()>>>,
        _: &request::Request<'a>,
        _: <T as head::Fields<'a>>::Slots,
        _: reply::Out<'o, C>,
    ) -> ops::ControlFlow<sark::Wait, reply::Sent>
    where
        'd: 'w,
    {
        ops::ControlFlow::Break(sark::Wait::NONE)
    }
}

#[derive(sark::Query, Clone, Copy)]
struct Sum {
    a: i64,
    b: i64,
}

#[derive(sark::Query, Clone, Copy)]
struct Loose {
    a: Option<u8>,
    #[query(default = 7)]
    b: i16,
    #[query(name = "long-name", clamp = 1..=50, default = 10)]
    c: u32,
    d: Option<num::NonZeroU16>,
}

trait Values {
    fn values(&self) -> [Option<i64>; 4];
}

impl Values for Sum {
    fn values(&self) -> [Option<i64>; 4] {
        [Some(self.a), Some(self.b), None, None]
    }
}

impl Values for Loose {
    fn values(&self) -> [Option<i64>; 4] {
        let d = self.d.map(|d| d.get().into());
        [
            self.a.map(i64::from),
            Some(self.b.into()),
            Some(self.c.into()),
            d,
        ]
    }
}

fn show<'a, T>(head: &'a head::Head<'a>, slots: T::Slots) -> String
where
    T: request::Argument<'a> + Values,
{
    use sark::request::Body;
    let req = request::Request::new(head, Body::NONE, &None);
    format!("{:?}", T::take(&req, slots).map(|page| page.values()))
}

fn same<T, H>(dice: &mut dope_test::Dice) -> usize
where
    T: for<'a> request::Argument<'a> + Values + Copy,
    T: for<'a> head::Fields<'a, Held = H>,
{
    let reads = request::Keys::of::<Hand, Page<T>>().is_some();
    assert!(reads);
    let all: &'static [head::Path] = Box::leak(Box::new([head::Path::new(0, "/sum", reads)]));
    let paths: &'static head::Paths = Box::leak(Box::new(head::Paths::new(all)));
    let mut block = Box::<rows::Rows>::default();
    let mut query = rows::Pad::default();
    let mut pad = rows::Pad::default();
    let mut good = 0;
    for _ in 0..40_000 {
        let mut text = "/sum?".to_owned();
        for at in 0..dice.roll(5) {
            if at != 0 && dice.roll(30) != 0 {
                text.push('&');
            }
            let at = if dice.roll(9) == 0 { dice.roll(5) } else { at };
            text.push_str(["a", "b", "long-name", "d", "%61"][at]);
            text.push_str(if dice.roll(40) == 0 { "" } else { "=" });
            let most = if dice.roll(4) == 0 { 1 } else { 10 };
            for _ in 0..[0, 1, 1, 2, 2, 3, 5, 9, 10, 18, 19, 20, 40][dice.roll(13)] {
                text.push((b'9' - dice.roll(most) as u8) as char);
            }
            text.push_str(["", "", "", "", "", "", "", "", "-1", "+", "x", "&"][dice.roll(12)]);
        }
        let code = code(text.as_bytes());
        if code.len() > 126 {
            continue;
        }
        let rest = [&[128 | code.len() as u8], &code[..]].concat();
        let said = [true, false].map(|is_coded| {
            pad.cut(0);
            let mut tally = rows::Tally::default();
            use dope_manifold::io::Seen;
            use dope_test::{Clock, Turn};
            use sark::Spare;
            let mut open = block.open(&mut tally);
            open.add(&rows::Statics::TWO[1]);
            open.add(&rows::Statics::TWO[5]);
            if is_coded {
                let tail = path(&mut open, &rest, paths, &mut pad);
                assert_eq!(tail, Ok(&b""[..]));
            } else {
                let label = pad.label(rows::Part::Plain(b":path")).expect("room");
                open.add(
                    &pad.row(label, rows::Part::Plain(text.as_bytes()))
                        .expect("room"),
                );
            }
            let label = pad.label(rows::Part::Plain(b":authority")).expect("room");
            open.add(&pad.row(label, rows::Part::Plain(b"a")).expect("room"));
            let most = open.size();
            open.close(&mut pad).expect("room");
            let mut taken = Vec::new();
            let section = rows::Section::new(&block, &pad, &tally);
            let sound = section.sound().expect("a request");
            let mut head = sound.head();
            if is_coded {
                let slots = sound
                    .asks::<Hand, Page<T>>(&mut query)
                    .expect("a sound code");
                taken.push(show::<T>(&head, slots));
            }
            head = sound.letters(&mut query).expect("a sound code");
            taken.push(show::<T>(&head, sound.read::<T>(head.target.query)));
            let turn = Turn::new();
            let pass = turn.pass(Clock::tick(0));
            let spare = &mut Spare::new(0);
            let kept = sound.keep::<T>(spare, (&head, b""), (0, false), &Seen::from(&pass));
            let kept = kept.expect("room");
            taken.push(show::<T>(&head, kept.head().read::<T>()));
            taken.dedup();
            (most, taken)
        });
        let [(most, one), (size, two)] = said;
        assert!(most >= size, "{text}");
        assert_eq!(one, two, "{text}");
        assert_eq!(one.len(), 1, "{text}: {one:?}");
        good += usize::from(one[0].starts_with("Ok"));
    }
    good
}

/// written by hand: it asks for its names in another order than it says them, or for one alone
#[derive(Clone, Copy)]
struct Turned<const ALL: bool>([Option<i64>; 2]);

impl<'a, const ALL: bool> head::Fields<'a> for Turned<ALL> {
    const QUERY: head::List = head::List::of(&["a", "b"]);
    const NUMBERS: bool = true;

    type Slots = [head::Slot<i64>; 2];
    type Held = head::Own<Self::Slots>;

    fn pairs<S: request::Source<'a>>(slots: &mut Self::Slots, source: &mut S) {
        for (at, name) in [(1, b"b="), (0, b"a=")] {
            if (ALL || at == 1) && source.open(name).is_ok() {
                Self::answer(slots, at, source);
            }
        }
    }

    fn answer<S: request::Source<'a>>(slots: &mut Self::Slots, at: usize, source: &mut S) {
        use sark::request::{By, Digits as _};
        By::<i64>::NEW.read(&mut slots[at], source);
    }

    fn is_full(slots: &Self::Slots) -> bool {
        slots.iter().all(|slot| !slot.is_free())
    }
}

impl<'a, const ALL: bool> request::Argument<'a> for Turned<ALL> {
    fn take(_: &request::Request<'a>, slots: Self::Slots) -> Result<Self, sark::Refusal> {
        let [a, b] = slots.map(|slot| match slot {
            head::Slot::Good(value) => Ok(Some(value)),
            head::Slot::Free => Ok(None),
            head::Slot::Wrong(_) => Err(sark::Refusal::Bad),
        });
        Ok(Self([a?, b?]))
    }
}

impl<const ALL: bool> Values for Turned<ALL> {
    fn values(&self) -> [Option<i64>; 4] {
        [self.0[0], self.0[1], None, None]
    }
}

#[test]
fn turned() {
    let mut dice = dope_test::Dice(0x0dd0_0dd0);
    for good in [
        same::<Turned<true>, _>(&mut dice),
        same::<Turned<false>, _>(&mut dice),
    ] {
        assert!(good > 4_000, "{good}");
    }
}

#[test]
fn numbers() {
    let mut dice = dope_test::Dice(0x0bad_cafe_dead_beef);
    for good in [same::<Sum, _>(&mut dice), same::<Loose, _>(&mut dice)] {
        assert!(good > 4_000, "{good}");
    }
}

#[derive(Clone, Copy)]
struct Raw;

impl<'a> head::Fields<'a> for Raw {
    type Slots = ();
    type Held = head::Reads;
}

#[test]
fn raw() {
    let reads = request::Keys::of::<Hand, Page<(Sum, Raw)>>().is_some();
    let all = Box::leak(Box::new([head::Path::new(0, "/sum", reads)]));
    let paths: &'static head::Paths = Box::leak(Box::new(head::Paths::new(all)));
    let mut block = Box::<rows::Rows>::default();
    let mut pad = rows::Pad::default();
    let code = code(b"/sum?a=13&b=42");
    let rest = [&[128 | code.len() as u8], &code[..]].concat();
    let mut tally = rows::Tally::default();
    let mut open = block.open(&mut tally);
    open.add(&rows::Statics::TWO[1]);
    open.add(&rows::Statics::TWO[5]);
    let host = pad.label(rows::Part::Plain(b":authority")).expect("room");
    open.add(&pad.row(host, rows::Part::Plain(b"a")).expect("room"));
    assert_eq!(path(&mut open, &rest, paths, &mut pad), Ok(&b""[..]));
    open.close(&mut pad).expect("room");
    let section = rows::Section::new(&block, &pad, &tally);
    let sound = section.sound().expect("a request");
    let ask = sound.head();
    let letters = &mut rows::Pad::default();
    assert!(sound.asks::<Hand, Page<(Sum, Raw)>>(letters).is_ok());
    assert_eq!(
        ask.target.query, b"a=13&b=42",
        "whoever says nothing sees the letters"
    );
}

/// a name whose letters may not stand in a target is no name in its code either
#[test]
fn names() {
    #[derive(sark::Query, Clone, Copy)]
    struct Word {
        #[query(name = "page")]
        _it: Option<u32>,
    }
    #[derive(sark::Query, Clone, Copy)]
    struct Dot {
        #[query(name = "page.number")]
        _it: Option<u32>,
    }
    #[derive(sark::Query, Clone, Copy)]
    struct Question {
        #[query(name = "page?")]
        _it: Option<u32>,
    }
    #[derive(sark::Query, Clone, Copy)]
    struct Colon {
        #[query(name = "a:b")]
        _it: Option<u32>,
    }
    #[derive(sark::Query, Clone, Copy)]
    struct Quote {
        #[query(name = "it's")]
        _it: Option<u32>,
    }
    #[derive(sark::Query, Clone, Copy)]
    struct Bracket {
        #[query(name = "page[number]")]
        _it: Option<u32>,
    }
    #[derive(sark::Query, Clone, Copy)]
    struct Bar {
        #[query(name = "x|y")]
        _it: Option<u32>,
    }
    #[derive(sark::Query, Clone, Copy)]
    struct Caret {
        #[query(name = "z^2")]
        _it: Option<u32>,
    }
    #[derive(sark::Query, Clone, Copy)]
    struct Blank {
        #[query(name = "a b")]
        _it: Option<u32>,
    }
    #[derive(sark::Query, Clone, Copy)]
    struct Umlaut {
        #[query(name = "gr\u{f6}\u{df}e")]
        _it: Option<u32>,
    }
    #[derive(sark::Query, Clone, Copy)]
    struct Equal {
        #[query(name = "a=b")]
        _it: Option<u32>,
    }
    #[derive(sark::Query, Clone, Copy)]
    struct Plus {
        #[query(name = "a+b")]
        _it: Option<u32>,
    }
    #[derive(sark::Query, Clone, Copy)]
    struct Percent {
        #[query(name = "50%")]
        _it: Option<u32>,
    }
    for (got, want) in const {
        [
            (request::Keys::of::<Hand, Page<Word>>().is_some(), true),
            (request::Keys::of::<Hand, Page<Dot>>().is_some(), true),
            (request::Keys::of::<Hand, Page<Question>>().is_some(), true),
            (request::Keys::of::<Hand, Page<Colon>>().is_some(), true),
            (request::Keys::of::<Hand, Page<Quote>>().is_some(), true),
            (request::Keys::of::<Hand, Page<Bracket>>().is_some(), false),
            (request::Keys::of::<Hand, Page<Bar>>().is_some(), false),
            (request::Keys::of::<Hand, Page<Caret>>().is_some(), false),
            (request::Keys::of::<Hand, Page<Blank>>().is_some(), false),
            (request::Keys::of::<Hand, Page<Umlaut>>().is_some(), false),
            (request::Keys::of::<Hand, Page<Equal>>().is_some(), false),
            (request::Keys::of::<Hand, Page<Plus>>().is_some(), false),
            (request::Keys::of::<Hand, Page<Percent>>().is_some(), false),
        ]
    } {
        assert_eq!(got, want);
    }
}
