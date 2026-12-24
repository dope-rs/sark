use sark_fiber::run;
use std::net;

struct Pick;

impl<'d, A: sark::App<'d>> sark::Visit<'d, A> for Pick {
    type Out = Result<&'static str, sark::Refusal>;

    fn page<P: sark::Page<'d, A>>(self, _: P) -> Self::Out {
        Ok(P::ROUTE)
    }

    fn miss(self, refusal: sark::Refusal) -> Self::Out {
        Err(refusal)
    }
}

#[derive(sark::Server)]
#[server(inputs = net::SocketAddr, policy = run::Public, h1 = *inputs)]
struct Fixed;

#[sark::routes]
impl Fixed {
    #[get("/")]
    const P1: u32 = 1;
    #[get("/a")]
    const P2: u32 = 2;
    #[get("/ab")]
    const P3: u32 = 3;
    #[get("/abc")]
    const P4: u32 = 4;
    #[get("/abcd")]
    const P5: u32 = 5;
    #[get("/abcde")]
    const P6: u32 = 6;
    #[get("/abcdef")]
    const P7: u32 = 7;
    #[get("/abcdefg")]
    const P8: u32 = 8;
    #[get("/abcdefgh")]
    const P9: u32 = 9;
    #[get("/abcdefghi")]
    const P10: u32 = 10;
    #[get("/abcdefghij")]
    const P11: u32 = 11;
    #[get("/abcdefghijk")]
    const P12: u32 = 12;
    #[get("/abcdefghijkl")]
    const P13: u32 = 13;
    #[get("/abcdefghijklm")]
    const P14: u32 = 14;
    #[get("/abcdefghijklmn")]
    const P15: u32 = 15;
    #[get("/abcdefghijklmno")]
    const P16: u32 = 16;
    #[get("/abcdefghijklmnop")]
    const P17: u32 = 17;
    #[get("/abcdefghijklmnopq")]
    const P18: u32 = 18;
    #[get("/abcdefghijklmnopqr")]
    const P19: u32 = 19;
    #[get("/abcdefghijklmnopqrs")]
    const P20: u32 = 20;
    #[get("/abcdefghijklmnopqrst")]
    const P21: u32 = 21;
    #[get("/abcdefghijklmnopqrstu")]
    const P22: u32 = 22;
    #[get("/abcdefghijklmnopqrstuv")]
    const P23: u32 = 23;
    #[get("/abcdefghijklmnopqrstuvw")]
    const P24: u32 = 24;
    #[get("/abcdefghijklmnopqrstuvwx")]
    const P25: u32 = 25;
    #[get("/abcdefghijklmnopqrstuvwxy")]
    const P26: u32 = 26;
    #[get("/abcdefghijklmnopqrstuvwxyz")]
    const P27: u32 = 27;
    #[get("/abcdefghijklmnopqrstuvwxyz0")]
    const P28: u32 = 28;
    #[get("/abcdefghijklmnopqrstuvwxyz01")]
    const P29: u32 = 29;
    #[get("/abcdefghijklmnopqrstuvwxyz012")]
    const P30: u32 = 30;
    #[get("/abcdefghijklmnopqrstuvwxyz0123")]
    const P31: u32 = 31;
    #[get("/abcdefghijklmnopqrstuvwxyz01234")]
    const P32: u32 = 32;
    #[get("/abcdefghijklmnopqrstuvwxyz012345")]
    const P33: u32 = 33;
    #[get("/abcdefghijklmnopqrstuvwxyz0123456")]
    const P34: u32 = 34;
    #[get("/abcdefghijklmnopqrstuvwxyz01234567")]
    const P35: u32 = 35;
    #[get("/abcdefghijklmnopqrstuvwxyz012345678")]
    const P36: u32 = 36;
    #[get("/abcdefghijklmnopqrstuvwxyz0123456789")]
    const P37: u32 = 37;
    #[get("/abcdefghijklmnopqrstuvwxyz0123456789A")]
    const P38: u32 = 38;
    #[get("/abcdefghijklmnopqrstuvwxyz0123456789AB")]
    const P39: u32 = 39;
    #[get("/abcdefghijklmnopqrstuvwxyz0123456789ABC")]
    const P40: u32 = 40;
    #[get("/v1/accounts/recorda")]
    const A: u32 = 1;
    #[get("/v1/accounts/recordb")]
    const B: u32 = 2;
    #[get("/v1/accounts/recordc")]
    const C: u32 = 3;
    #[get("/v1/accounts/recordd")]
    const D: u32 = 4;
    #[get("/v1/accounts/recorde")]
    const E: u32 = 5;
    #[get("/v1/accounts/recordf")]
    const F: u32 = 6;
    #[get("/v1/accounts/recordg")]
    const G: u32 = 7;
    #[get("/v1/accounts/recordh")]
    const H: u32 = 8;
    #[get("/v1/accounts/recordi")]
    const I: u32 = 9;
    #[get("/v1/accounts/recordj")]
    const J: u32 = 10;
    #[get("/v1/accounts/recordk")]
    const K: u32 = 11;
    #[get("/v1/accounts/recordl")]
    const L: u32 = 12;
    #[get("/v1/accounts/recordm")]
    const M: u32 = 13;
    #[get("/v1/accounts/recordn")]
    const N: u32 = 14;
    #[get("/v1/accounts/recordo")]
    const O: u32 = 15;
    #[get("/v1/accounts/recordp")]
    const P: u32 = 16;
    #[get("/v1/accounts/recordq")]
    const Q: u32 = 17;
    #[get("/v1/accounts/recordr")]
    const R: u32 = 18;
    #[get("/v1/accounts/records")]
    const S: u32 = 19;
    #[get("/v1/accounts/recordt")]
    const T: u32 = 20;
    #[get("/v1/accounts/recordu")]
    const U: u32 = 21;
    #[get("/v1/accounts/recordv")]
    const V: u32 = 22;
    #[get("/v1/accounts/recordw")]
    const W: u32 = 23;
    #[get("/v1/accounts/recordx")]
    const X: u32 = 24;
    #[get("/v1/accounts/recordy")]
    const Y: u32 = 25;
    #[get("/v1/accounts/recordz")]
    const Z: u32 = 26;
    #[get("/v1/accounts/recordA")]
    const U1: u32 = 27;
    #[get("/v1/accounts/recordB")]
    const U2: u32 = 28;
    #[get("/v1/accounts/recordC")]
    const U3: u32 = 29;
    #[get("/v1/accounts/recordD")]
    const U4: u32 = 30;
    #[get("/v1/accounts/recordE")]
    const U5: u32 = 31;
    #[get("/v1/accounts/recordF")]
    const U6: u32 = 32;
    #[get("/v1/accounts/recordG")]
    const U7: u32 = 33;
    #[get("/v1/accounts/recordH")]
    const U8: u32 = 34;
    #[get("/v1/accounts/recordI")]
    const U9: u32 = 35;
    #[get("/v1/accounts/recordJ")]
    const U10: u32 = 36;
    #[get("/v1/accounts/recordK")]
    const U11: u32 = 37;
    #[get("/v1/accounts/recordL")]
    const U12: u32 = 38;
    #[get("/v1/accounts/recordM")]
    const U13: u32 = 39;
    #[get("/v1/accounts/recordN")]
    const U14: u32 = 40;
    #[get("/v1/accounts/recordO")]
    const U15: u32 = 41;
    #[get("/v1/accounts/recordP")]
    const U16: u32 = 42;
    #[get("/v1/accounts/recordQ")]
    const U17: u32 = 43;
    #[get("/v1/accounts/recordR")]
    const U18: u32 = 44;
    #[get("/v1/accounts/recordS")]
    const U19: u32 = 45;
    #[get("/v1/accounts/recordT")]
    const U20: u32 = 46;
    #[get("/v1/accounts/recordU")]
    const U21: u32 = 47;
    #[get("/v1/accounts/recordV")]
    const U22: u32 = 48;
    #[get("/v1/accounts/recordW")]
    const U23: u32 = 49;
    #[get("/v1/accounts/recordX")]
    const U24: u32 = 50;
    #[get("/v1/accounts/recordY")]
    const U25: u32 = 51;
    #[get("/v1/accounts/recordZ")]
    const U26: u32 = 52;
    #[get("/v1/accounts/record0")]
    const N0: u32 = 53;
    #[get("/v1/accounts/record1")]
    const N1: u32 = 54;
    #[get("/v1/accounts/record2")]
    const N2: u32 = 55;
    #[get("/v1/accounts/record3")]
    const N3: u32 = 56;
    #[get("/v1/accounts/record4")]
    const N4: u32 = 57;
    #[get("/v1/accounts/record5")]
    const N5: u32 = 58;
    #[get("/v1/accounts/record6")]
    const N6: u32 = 59;
    #[get("/v1/accounts/record7")]
    const N7: u32 = 60;
}

#[derive(sark::Server)]
#[server(inputs = net::SocketAddr, policy = run::Public, h1 = *inputs)]
struct Pair;

#[sark::routes]
impl Pair {
    #[get(
        "/v1/ant/:id/ant/:at",
        "/v1/bat/:id/bat/:at",
        "/v1/cat/:id/cat/:at",
        "/v1/dog/:id/dog/:at",
        "/v1/elk/:id/elk/:at",
        "/v1/fox/:id/fox/:at",
        "/v1/goat/:id/goat/:at",
        "/v1/hare/:id/hare/:at",
        "/v1/ibis/:id/ibis/:at",
        "/v1/jay/:id/jay/:at"
    )]
    fn ant(&self, id: u32, at: u32) -> u32 {
        id ^ at
    }

    #[get(
        "/v1/ant/:id/bat/:at",
        "/v1/bat/:id/cat/:at",
        "/v1/cat/:id/dog/:at",
        "/v1/dog/:id/elk/:at",
        "/v1/elk/:id/fox/:at",
        "/v1/fox/:id/goat/:at",
        "/v1/goat/:id/hare/:at",
        "/v1/hare/:id/ibis/:at",
        "/v1/ibis/:id/jay/:at",
        "/v1/jay/:id/ant/:at"
    )]
    fn bat(&self, id: u32, at: u32) -> u32 {
        id ^ at
    }

    #[get(
        "/v1/ant/:id/cat/:at",
        "/v1/bat/:id/dog/:at",
        "/v1/cat/:id/elk/:at",
        "/v1/dog/:id/fox/:at",
        "/v1/elk/:id/goat/:at",
        "/v1/fox/:id/hare/:at",
        "/v1/goat/:id/ibis/:at",
        "/v1/hare/:id/jay/:at",
        "/v1/ibis/:id/ant/:at",
        "/v1/jay/:id/bat/:at"
    )]
    fn cat(&self, id: u32, at: u32) -> u32 {
        id ^ at
    }

    #[get(
        "/v1/ant/:id/dog/:at",
        "/v1/bat/:id/elk/:at",
        "/v1/cat/:id/fox/:at",
        "/v1/dog/:id/goat/:at",
        "/v1/elk/:id/hare/:at",
        "/v1/fox/:id/ibis/:at",
        "/v1/goat/:id/jay/:at",
        "/v1/hare/:id/ant/:at",
        "/v1/ibis/:id/bat/:at",
        "/v1/jay/:id/cat/:at"
    )]
    fn dog(&self, id: u32, at: u32) -> u32 {
        id ^ at
    }

    #[get(
        "/v1/ant/:id/elk/:at",
        "/v1/bat/:id/fox/:at",
        "/v1/cat/:id/goat/:at",
        "/v1/dog/:id/hare/:at",
        "/v1/elk/:id/ibis/:at",
        "/v1/fox/:id/jay/:at",
        "/v1/goat/:id/ant/:at",
        "/v1/hare/:id/bat/:at",
        "/v1/ibis/:id/cat/:at",
        "/v1/jay/:id/dog/:at"
    )]
    fn elk(&self, id: u32, at: u32) -> u32 {
        id ^ at
    }

    #[get(
        "/v1/ant/:id/fox/:at",
        "/v1/bat/:id/goat/:at",
        "/v1/cat/:id/hare/:at",
        "/v1/dog/:id/ibis/:at",
        "/v1/elk/:id/jay/:at",
        "/v1/fox/:id/ant/:at",
        "/v1/goat/:id/bat/:at",
        "/v1/hare/:id/cat/:at",
        "/v1/ibis/:id/dog/:at",
        "/v1/jay/:id/elk/:at"
    )]
    fn fox(&self, id: u32, at: u32) -> u32 {
        id ^ at
    }

    #[get(
        "/v1/ant/:id/goat/:at",
        "/v1/bat/:id/hare/:at",
        "/v1/cat/:id/ibis/:at",
        "/v1/dog/:id/jay/:at",
        "/v1/elk/:id/ant/:at",
        "/v1/fox/:id/bat/:at",
        "/v1/goat/:id/cat/:at",
        "/v1/hare/:id/dog/:at",
        "/v1/ibis/:id/elk/:at",
        "/v1/jay/:id/fox/:at"
    )]
    fn goat(&self, id: u32, at: u32) -> u32 {
        id ^ at
    }

    #[get(
        "/v1/ant/:id/hare/:at",
        "/v1/bat/:id/ibis/:at",
        "/v1/cat/:id/jay/:at",
        "/v1/dog/:id/ant/:at",
        "/v1/elk/:id/bat/:at",
        "/v1/fox/:id/cat/:at",
        "/v1/goat/:id/dog/:at",
        "/v1/hare/:id/elk/:at",
        "/v1/ibis/:id/fox/:at",
        "/v1/jay/:id/goat/:at"
    )]
    fn hare(&self, id: u32, at: u32) -> u32 {
        id ^ at
    }

    #[get(
        "/v1/ant/:id/ibis/:at",
        "/v1/bat/:id/jay/:at",
        "/v1/cat/:id/ant/:at",
        "/v1/dog/:id/bat/:at",
        "/v1/elk/:id/cat/:at",
        "/v1/fox/:id/dog/:at",
        "/v1/goat/:id/elk/:at",
        "/v1/hare/:id/fox/:at",
        "/v1/ibis/:id/goat/:at",
        "/v1/jay/:id/hare/:at"
    )]
    fn ibis(&self, id: u32, at: u32) -> u32 {
        id ^ at
    }

    #[get(
        "/v1/ant/:id/jay/:at",
        "/v1/bat/:id/ant/:at",
        "/v1/cat/:id/bat/:at",
        "/v1/dog/:id/cat/:at",
        "/v1/elk/:id/dog/:at",
        "/v1/fox/:id/elk/:at",
        "/v1/goat/:id/fox/:at",
        "/v1/hare/:id/goat/:at",
        "/v1/ibis/:id/hare/:at",
        "/v1/jay/:id/ibis/:at"
    )]
    fn jay(&self, id: u32, at: u32) -> u32 {
        id ^ at
    }
}

#[derive(sark::Server)]
#[server(inputs = net::SocketAddr, policy = run::Public, h1 = *inputs)]
struct Mixed;

#[sark::routes]
impl Mixed {
    #[get("/")]
    const ROOT: u32 = 1;
    #[get("/a/4/end")]
    const END: u32 = 2;
    #[head("/a/4/end")]
    const HEAD: u32 = 3;
    #[put("/a/4/:_")]
    const FILE: u32 = 4;
    #[post("/a/:_/end")]
    const NAME: u32 = 5;
    #[patch("/a/:_/end/:_")]
    const EDIT: u32 = 6;
    #[delete("/a/:_/:_")]
    const DROP: u32 = 7;
    #[options("/a/:_/*_")]
    const INFO: u32 = 8;
    #[get("/a/*_")]
    const REST: u32 = 9;
    #[get("/a//b")]
    const GAP: u32 = 10;
    #[get("/a//:_/")]
    const EMPTY: u32 = 11;
    #[get("/a/:_")]
    const ONE: u32 = 12;
    #[head("/a/:_")]
    const CHECK: u32 = 13;
    #[get("/a/:_/")]
    const DIR: u32 = 14;
    #[get("/:_/4/deep")]
    const DEEP: u32 = 15;
    #[get("/:_/4/deep/:_")]
    const LAST: u32 = 16;
    #[post("/:_/4/deep/*_")]
    const MORE: u32 = 17;
    #[get("/*_")]
    const ANY: u32 = 18;
}

fn fits(pattern: &str, path: &[u8]) -> bool {
    let mut parts = path.split(|b| *b == b'/');
    for spec in pattern.as_bytes().split(|b| *b == b'/') {
        let Some(part) = parts.next() else {
            return false;
        };
        match spec {
            [b'*', ..] => return !part.is_empty() || parts.next().is_some(),
            [b':', ..] if !part.is_empty() => (),
            _ if spec == part => (),
            _ => return false,
        }
    }
    parts.next().is_none()
}

struct Rule {
    verb: sark::Verb,
    path: String,
    label: String,
}

fn rule(verb: sark::Verb, path: String) -> Rule {
    Rule {
        verb,
        label: format!("{} {path}", verb.as_str()),
        path,
    }
}

fn check<'d, A: sark::App<'d>>(mut list: Vec<Rule>, miss: Result<&str, sark::Refusal>) {
    list.sort_by_cached_key(|item| {
        item.path
            .split('/')
            .map(|s| match s.as_bytes() {
                [b'*', ..] => 2,
                [b':', ..] => 1,
                _ => 0,
            })
            .collect::<Vec<_>>()
    });
    let trial = |verb: sark::Verb, path: &[u8]| {
        use sark::{Allow, head::Found};
        let actual = A::route(verb, Found::Text(path), Pick);
        let is_fixed = !path.contains(&b':') && !path.contains(&b'*');
        if is_fixed && list.iter().any(|item| item.path.as_bytes() == path) {
            let mut known = (0..)
                .map_while(|at| A::PATHS.get(at))
                .map(|path| Found::Known(path, 0));
            let known = known.find(|known| known.text() == path);
            let known = known.expect("a fixed path stands before the open ones");
            assert_eq!(A::route(verb, known, Pick), actual, "{path:?}");
        }
        let Some(first) = list.iter().find(|item| fits(&item.path, path)) else {
            let want = match verb {
                sark::Verb::Connect => Err(sark::Refusal::Missing),
                _ => miss,
            };
            assert_eq!(actual, want, "{verb:?} {path:?}");
            return;
        };
        let mut allow = Allow::only(first.verb);
        let mut selected = None;
        for item in &list {
            if item.path == first.path {
                allow = allow.with(item.verb);
                if item.verb == sark::Verb::Get {
                    allow = allow.with(sark::Verb::Head);
                    if verb == sark::Verb::Head && selected.is_none() {
                        selected = Some(item.label.as_str());
                    }
                }
                if item.verb == verb {
                    selected = Some(item.label.as_str());
                }
            }
        }
        assert_eq!(
            actual,
            selected.ok_or(sark::Refusal::Method(allow)),
            "{verb:?} {path:?}"
        );
    };
    for item in &list {
        for verb in sark::Verb::ALL {
            trial(verb, item.path.as_bytes());
        }
    }
    for path in [
        "",
        "a",
        "//",
        "/a//",
        "/a/4/end/x",
        "/a/45/end",
        "/a/4//",
        "/a/%2F/end",
        "/a/4/x/y",
        "/a/4/",
        "/z/4/deep/",
        "/z/4/deep//",
        "/z/4/deep/x/y",
    ] {
        for verb in sark::Verb::ALL {
            trial(verb, path.as_bytes());
        }
    }
    use dope_test::Dice;
    let mut dice = Dice(0xabc1357);
    let mut path = Vec::new();
    for _ in 0..200_000 {
        let a = list[dice.roll(list.len())].path.as_bytes();
        let b = list[dice.roll(list.len())].path.as_bytes();
        path.clear();
        path.extend_from_slice(&a[..dice.roll(a.len() + 1)]);
        for _ in 0..dice.roll(4) {
            path.push(if dice.roll(4) == 0 {
                b'/'
            } else {
                dice.roll(256) as u8
            });
        }
        if dice.roll(3) != 0 {
            path.extend_from_slice(&b[dice.roll(b.len() + 1)..]);
        }
        trial(dice.pick(&sark::Verb::ALL), &path);
    }
}

fn records(n: usize) -> Vec<Rule> {
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ01234567"
        .chars()
        .take(n)
        .map(|c| rule(sark::Verb::Get, format!("/v1/accounts/record{c}")))
        .collect()
}

#[test]
fn fixed() {
    let text = "/abcdefghijklmnopqrstuvwxyz0123456789ABC";
    let mut list = records(60);
    list.extend((1..=text.len()).map(|i| rule(sark::Verb::Get, text[..i].to_owned())));
    check::<Fixed>(list, Err(sark::Refusal::Missing));
}

#[test]
fn pair() {
    let words = [
        "ant", "bat", "cat", "dog", "elk", "fox", "goat", "hare", "ibis", "jay",
    ];
    let mut list = Vec::new();
    for (i, a) in words.iter().enumerate() {
        for (j, b) in words.iter().enumerate() {
            let name = words[(j + words.len() - i) % words.len()];
            list.push(Rule {
                verb: sark::Verb::Get,
                path: format!("/v1/{a}/:id/{b}/:at"),
                label: format!("GET /v1/ant/:id/{name}/:at"),
            });
        }
    }
    check::<Pair>(list, Err(sark::Refusal::Missing));
}

#[test]
fn mixed() {
    let list = [
        (sark::Verb::Get, "/"),
        (sark::Verb::Get, "/a/4/end"),
        (sark::Verb::Head, "/a/4/end"),
        (sark::Verb::Put, "/a/4/:_"),
        (sark::Verb::Post, "/a/:_/end"),
        (sark::Verb::Patch, "/a/:_/end/:_"),
        (sark::Verb::Delete, "/a/:_/:_"),
        (sark::Verb::Options, "/a/:_/*_"),
        (sark::Verb::Get, "/a/*_"),
        (sark::Verb::Get, "/a//b"),
        (sark::Verb::Get, "/a//:_/"),
        (sark::Verb::Get, "/a/:_"),
        (sark::Verb::Head, "/a/:_"),
        (sark::Verb::Get, "/a/:_/"),
        (sark::Verb::Get, "/:_/4/deep"),
        (sark::Verb::Get, "/:_/4/deep/:_"),
        (sark::Verb::Post, "/:_/4/deep/*_"),
        (sark::Verb::Get, "/*_"),
    ];
    check::<Mixed>(
        list.map(|(v, p)| rule(v, p.to_owned())).into(),
        Err(sark::Refusal::Missing),
    );
}

#[derive(sark::Server)]
#[server(inputs = net::SocketAddr, policy = run::Public, h1 = *inputs)]
struct Five;

#[sark::routes]
impl Five {
    #[get("/v1/accounts/recorda")]
    const A: u32 = 1;
    #[get("/v1/accounts/recordb")]
    const B: u32 = 2;
    #[get("/v1/accounts/recordc")]
    const C: u32 = 3;
    #[get("/v1/accounts/recordd")]
    const D: u32 = 4;
    #[get("/v1/accounts/recorde")]
    const E: u32 = 5;
    #[fallback]
    const ELSE: u32 = 0;
}

#[test]
fn fallback() {
    check::<Five>(records(5), Ok("*"));
}
