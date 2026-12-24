// Our derives must emit no unnecessary qualifications.
#![deny(unused_qualifications)]

pub mod common;

use crate::common::Text as _;
use sark::{json, request};

fn parse<T: for<'a> sark::Decode<'a>>(text: &str) -> Result<T, (request::Invalid, Option<&str>)> {
    let read = json::Reader::parse::<T, _>(text.as_bytes());
    read.map_err(|error| (error.cause, error.name))
}

#[derive(Clone, Debug, Default, PartialEq, sark::Decode, sark::Encode)]
struct Terms {
    price: u64,
    #[json(omit)]
    note: Option<String>,
}

#[derive(Clone, Debug, PartialEq, sark::Decode, sark::Encode)]
struct Deep {
    #[json(flatten)]
    terms: Terms,
    side: bool,
}

#[derive(Clone, Debug, PartialEq, sark::Decode, sark::Encode)]
struct Order<T> {
    id: u32,
    #[json(flatten)]
    rest: T,
    #[json(name = "at", name = "time")]
    at: u64,
}

#[derive(Debug, PartialEq, sark::Decode, sark::Encode)]
#[json(tag = "type", case = "kebab-case")]
enum Frame {
    PlacedOrder(Order<Deep>),
    Trade {
        price: u8,
    },
    Ping,
    #[json(name = "sold", name = "SOLD")]
    Gone(Terms),
    #[json(other)]
    Other(String),
}

#[test]
fn arms() {
    let deep = Deep {
        terms: Terms {
            price: 7,
            note: Some("x".into()),
        },
        side: true,
    };
    let order = Order {
        id: 1,
        rest: deep,
        at: 9,
    };
    let text = r#"{"type":"placed-order","id":1,"price":7,"note":"x","side":true,"at":9}"#;
    assert_eq!(Frame::both(text), Frame::PlacedOrder(order.clone()));
    assert_eq!(
        Frame::both(r#"{"type":"trade","price":3}"#),
        Frame::Trade { price: 3 }
    );
    assert_eq!(Frame::both(r#"{"type":"ping"}"#), Frame::Ping);
    assert_eq!(
        Frame::both(r#"{"type":"sold","price":1}"#),
        Frame::Gone(Terms {
            price: 1,
            note: None,
        })
    );
    assert_eq!(
        Frame::both(r#"{"type":"news"}"#),
        Frame::Other("news".into())
    );
    for other in [
        r#"{"id":1,"price":7,"type":"placed-order","note":"x","side":true,"time":9}"#,
        r#"{"type":"placed-order","time":9,"side":true,"note":"x","price":7,"id":1}"#,
        r#" { "side" : true , "at" : 9 , "more" : [ { "id" : 2 } ] , "id" : 1 ,
            "n\u006fte" : "x" , "price" : 7 , "type" : "placed-order" } "#,
    ] {
        let want = Frame::PlacedOrder(order.clone());
        assert_eq!(parse::<Frame>(other), Ok(want), "{other}");
    }
    let gone = Frame::Gone(Terms {
        price: 1,
        note: None,
    });
    assert_eq!(parse::<Frame>(r#"{"type":"SOLD","price":1}"#), Ok(gone));
    let news = Frame::Other("n\"ews".into());
    let text = r#"{"a":[1,{"type":"ping"}],"type":"n\"ews","b":null}"#;
    assert_eq!(parse::<Frame>(text), Ok(news));
    for (bad, cause, name) in [
        (
            r#"{"type":"sold"}"#,
            request::Invalid::Missing,
            Some("price"),
        ),
        (
            r#"{"type":"sold","price":1,"type":"sold"}"#,
            request::Invalid::Twice,
            Some("type"),
        ),
        (
            r#"{"price":1,"type":"sold","type":"sold"}"#,
            request::Invalid::Twice,
            Some("type"),
        ),
        (
            r#"{"type":"sold","price":1,"price":2}"#,
            request::Invalid::Twice,
            Some("price"),
        ),
        (
            r#"{"type":"placed-order","id":1,"at":2,"time":3}"#,
            request::Invalid::Twice,
            Some("at"),
        ),
        (
            r#"{"type":"placed-order","id":1,"price":"x"}"#,
            request::Invalid::Type,
            Some("price"),
        ),
        (r#"{"type":"news","a":01}"#, request::Invalid::Number, None),
        (r#"{"type":"news","a":1,}"#, request::Invalid::Byte, None),
        (r#"{"type":"news","a":1"#, request::Invalid::End, None),
        (
            r#"{"type":"news","type":"b"}"#,
            request::Invalid::Twice,
            Some("type"),
        ),
        (r#"{"price":1}"#, request::Invalid::Missing, Some("type")),
        ("[]", request::Invalid::Type, Some("type")),
    ] {
        assert_eq!(parse::<Frame>(bad), Err((cause, name)), "{bad}");
    }
}

#[test]
fn flat() {
    let want = Order {
        id: 1,
        rest: (Terms {
            price: 7,
            note: None,
        }),
        at: 9,
    };
    assert_eq!(Order::<Terms>::both(r#"{"id":1,"price":7,"at":9}"#), want);
    for text in [
        r#"{"at":9,"price":7,"id":1}"#,
        r#"{"id":1,"at":9,"price":7}"#,
        r#"{"price":7,"id":1,"time":9,"x":{}}"#,
        r#"{ "id": 1, "price": 7, "at": 9 }"#,
    ] {
        assert_eq!(parse::<Order<Terms>>(text).as_ref(), Ok(&want), "{text}");
    }
    #[derive(Debug, PartialEq, sark::Decode)]
    struct Lent<'a> {
        #[json(flatten)]
        front: Name<'a>,
        #[json(flatten)]
        back: Free,
    }
    use std::borrow::Cow;
    #[derive(Debug, PartialEq, sark::Decode)]
    struct Name<'a> {
        name: Cow<'a, str>,
    }
    #[derive(Debug, PartialEq, sark::Decode)]
    struct Free {
        #[json(default)]
        few: u8,
        many: Option<u64>,
    }
    for (text, few, many) in [
        (r#"{"name":"a"}"#, 0, None),
        (r#"{"name":"a","few":1}"#, 1, None),
        (r#"{"name":"a","many":2}"#, 0, Some(2)),
        (r#"{"few":1,"many":2,"name":"a"}"#, 1, Some(2)),
        (r#"{"many":2,"name":"a","few":1}"#, 1, Some(2)),
    ] {
        let read = json::Reader::parse::<Lent<'_>, _>(text.as_bytes()).expect(text);
        let front = Name { name: "a".into() };
        assert_eq!(
            read,
            Lent {
                front,
                back: Free { few, many }
            },
            "{text}"
        );
        assert!(matches!(read.front.name, Cow::Borrowed("a")));
    }
    for end in 0..r#"{"name":"a","few":1}"#.len() {
        let text = &r#"{"name":"a","few":1}"#[..end];
        assert!(json::Reader::parse::<Lent<'_>, _>(text.as_bytes()).is_err());
    }
}

#[test]
fn words() {
    #[derive(Debug, PartialEq, sark::Decode, sark::Encode)]
    #[json(case = "SCREAMING_SNAKE_CASE")]
    enum Side {
        BuyNow,
        #[json(name = "ASK", name = "ask", name = "sell")]
        Ask,
        #[json(other)]
        Other(String),
    }
    assert_eq!(Side::both(r#""BUY_NOW""#), Side::BuyNow);
    assert_eq!(Side::both(r#""ASK""#), Side::Ask);
    assert_eq!(Side::both(r#""a\"b""#), Side::Other("a\"b".into()));
    for text in [r#""ask""#, r#" "sell" "#, r#""\u0061sk""#] {
        assert_eq!(parse::<Side>(text), Ok(Side::Ask), "{text}");
    }
    #[derive(Debug, PartialEq, sark::Decode, sark::Encode)]
    #[json(case = "lowercase")]
    enum Kind {
        InQueue,
        #[json(other)]
        Other,
    }
    assert_eq!(Kind::both(r#""inqueue""#), Kind::InQueue);
    assert_eq!(Kind::both(r#""other""#), Kind::Other);
    assert_eq!(parse::<Kind>(r#""x""#), Ok(Kind::Other));
    assert_eq!(parse::<Kind>("1"), Err((request::Invalid::Type, None)));
}

#[test]
fn cases() {
    #[derive(Debug, PartialEq, sark::Decode, sark::Encode)]
    #[json(tag = "t", case = "snake_case")]
    enum Snake {
        OneTwo { three_four: u8 },
    }
    assert_eq!(
        Snake::both(r#"{"t":"one_two","three_four":5}"#),
        Snake::OneTwo { three_four: 5 }
    );
    #[derive(Debug, PartialEq, sark::Decode, sark::Encode)]
    #[json(tag = "t", case = "camelCase")]
    enum Camel {
        OneTwo { three_four: u8 },
    }
    assert_eq!(
        Camel::both(r#"{"t":"oneTwo","threeFour":5}"#),
        Camel::OneTwo { three_four: 5 }
    );
    #[derive(Debug, PartialEq, sark::Decode, sark::Encode)]
    #[json(tag = "t", case = "kebab-case")]
    enum Kebab {
        OneTwo { three_four: u8 },
    }
    assert_eq!(
        Kebab::both(r#"{"t":"one-two","three-four":5}"#),
        Kebab::OneTwo { three_four: 5 }
    );
    #[derive(Debug, PartialEq, sark::Decode, sark::Encode)]
    #[json(tag = "t", case = "PascalCase")]
    enum Pascal {
        OneTwo { three_four: u8 },
    }
    assert_eq!(
        Pascal::both(r#"{"t":"OneTwo","ThreeFour":5}"#),
        Pascal::OneTwo { three_four: 5 }
    );
    #[derive(Debug, PartialEq, sark::Decode, sark::Encode)]
    #[json(tag = "t", case = "lowercase")]
    enum Lower {
        OneTwo { three_four: u8 },
    }
    assert_eq!(
        Lower::both(r#"{"t":"onetwo","three_four":5}"#),
        Lower::OneTwo { three_four: 5 }
    );
    #[derive(Debug, PartialEq, sark::Decode, sark::Encode)]
    #[json(tag = "t", case = "UPPERCASE")]
    enum Upper {
        OneTwo { three_four: u8 },
    }
    assert_eq!(
        Upper::both(r#"{"t":"ONETWO","THREE_FOUR":5}"#),
        Upper::OneTwo { three_four: 5 }
    );
    #[derive(Debug, PartialEq, sark::Decode, sark::Encode)]
    #[json(tag = "t", case = "SCREAMING_SNAKE_CASE")]
    enum Shout {
        OneTwo { three_four: u8 },
    }
    assert_eq!(
        Shout::both(r#"{"t":"ONE_TWO","THREE_FOUR":5}"#),
        Shout::OneTwo { three_four: 5 }
    );
    #[derive(Debug, PartialEq, sark::Decode, sark::Encode)]
    #[json(tag = "t", case = "SCREAMING-KEBAB-CASE")]
    enum Dash {
        OneTwo { three_four: u8 },
    }
    assert_eq!(
        Dash::both(r#"{"t":"ONE-TWO","THREE-FOUR":5}"#),
        Dash::OneTwo { three_four: 5 }
    );
    #[derive(Debug, PartialEq, sark::Decode, sark::Encode)]
    #[json(tag = "t", case = "camelCase", arms = "kebab-case")]
    enum Both {
        OneTwo { three_four: u8 },
    }
    assert_eq!(
        Both::both(r#"{"t":"one-two","threeFour":5}"#),
        Both::OneTwo { three_four: 5 }
    );
}

#[derive(Clone, Debug, PartialEq, sark::Decode, sark::Encode)]
#[json(tag = "type", case = "camelCase")]
enum Target<S> {
    Bet {
        #[json(name = "betId", name = "bet")]
        id: u32,
        #[json(omit)]
        part: Option<S>,
    },
    WholeTicket(Terms),
    Nothing,
    #[json(other)]
    Other(String),
}

#[derive(Clone, Debug, PartialEq, sark::Decode, sark::Encode)]
struct Asked<S> {
    ticket: u32,
    #[json(flatten)]
    target: Target<S>,
    last: bool,
}

#[derive(Debug, PartialEq, sark::Decode, sark::Encode)]
struct First {
    #[json(flatten)]
    target: Target<u8>,
}

#[test]
fn within() {
    let asked = |target| Asked {
        ticket: 5,
        target,
        last: true,
    };
    let terms = Terms {
        price: 3,
        note: None,
    };
    let bet = Target::Bet {
        id: 7,
        part: Some(9),
    };
    let none = Target::Bet { id: 7, part: None };
    for (text, target) in [
        (
            r#"{"ticket":5,"type":"bet","betId":7,"part":9,"last":true}"#,
            bet.clone(),
        ),
        (r#"{"ticket":5,"type":"bet","betId":7,"last":true}"#, none),
        (
            r#"{"ticket":5,"type":"wholeTicket","price":3,"last":true}"#,
            Target::WholeTicket(terms),
        ),
        (
            r#"{"ticket":5,"type":"nothing","last":true}"#,
            Target::Nothing,
        ),
        (
            r#"{"ticket":5,"type":"new","last":true}"#,
            Target::Other("new".into()),
        ),
    ] {
        assert_eq!(Asked::<u8>::both(text), asked(target));
    }
    for text in [
        r#"{"last":true,"part":9,"bet":7,"ticket":5,"type":"bet"}"#,
        r#"{"type":"bet","x":{"type":"new"},"betId":7,"part":9,"last":true,"ticket":5}"#,
        r#"{"ticket":5,"type":"bet","last":true,"betId":7,"part":9}"#,
        r#"{ "ticket" : 5 , "part" : 9 , "type" : "bet" , "betId" : 7 , "last" : true }"#,
    ] {
        assert_eq!(parse::<Asked<u8>>(text), Ok(asked(bet.clone())), "{text}");
    }
    assert_eq!(
        First::both(r#"{"type":"bet","betId":7,"part":9}"#),
        First {
            target: bet.clone(),
        }
    );
    assert_eq!(
        common::Text::write(&bet),
        r#"{"type":"bet","betId":7,"part":9}"#
    );
    for (bad, cause, name) in [
        (
            r#"{"ticket":5,"last":true}"#,
            request::Invalid::Missing,
            Some("type"),
        ),
        (
            r#"{"ticket":5,"type":"bet","last":true}"#,
            request::Invalid::Missing,
            Some("betId"),
        ),
        (
            r#"{"type":"bet","betId":7,"last":true}"#,
            request::Invalid::Missing,
            Some("ticket"),
        ),
        (
            r#"{"ticket":5,"type":7,"last":true}"#,
            request::Invalid::Type,
            Some("type"),
        ),
        (
            r#"{"ticket":5,"type":"nothing","type":"nothing","last":true}"#,
            request::Invalid::Twice,
            Some("type"),
        ),
        (
            r#"{"betId":7,"ticket":5,"bet":7,"type":"bet","last":true}"#,
            request::Invalid::Twice,
            Some("betId"),
        ),
        (
            r#"{"ticket":5,"type":"bet","betId":7,"last":true"#,
            request::Invalid::End,
            None,
        ),
    ] {
        assert_eq!(parse::<Asked<u8>>(bad), Err((cause, name)), "{bad}");
    }
}

#[test]
fn free() {
    use o3::data::bytes::json::Raw;
    use sark::json::Pairs;
    use std::collections::BTreeMap;
    #[derive(Debug, PartialEq, sark::Decode, sark::Encode)]
    struct Free {
        odds: Pairs<String, u32>,
        sorted: BTreeMap<String, Vec<bool>>,
    }
    assert_eq!(
        Free::both(r#"{"odds":{"b":1,"a\"":2},"sorted":{"x":[true],"y":[]}}"#),
        Free {
            odds: Pairs(vec![("b".into(), 1), ("a\"".into(), 2)]),
            sorted: [("y".into(), Vec::new()), ("x".into(), vec![true])].into(),
        }
    );
    assert_eq!(
        Free::both(r#"{"odds":{},"sorted":{}}"#),
        Free {
            odds: Pairs(Vec::new()),
            sorted: BTreeMap::new(),
        }
    );
    for (bad, cause) in [
        (
            r#"{"odds":{"a":1,"\u0061":1},"sorted":{}}"#,
            request::Invalid::Twice,
        ),
        (
            r#"{"odds":{},"sorted":{"a":[],"a":[]}}"#,
            request::Invalid::Twice,
        ),
        (r#"{"odds":[],"sorted":{}}"#, request::Invalid::Type),
        (r#"{"odds":{"a":"1"},"sorted":{}}"#, request::Invalid::Type),
        (r#"{"odds":{"a" 1},"sorted":{}}"#, request::Invalid::Byte),
    ] {
        assert_eq!(
            parse::<Free>(bad).map_err(|error| error.0),
            Err(cause),
            "{bad}"
        );
    }
    #[derive(sark::Decode, sark::Encode)]
    struct Kept<'a> {
        id: u8,
        lent: Raw<&'a str>,
        own: Option<Raw<String>>,
    }
    let text = r#"{"id":1,"lent":{ "a" : [1.0, "\u00e9é"] },"own":-0.10}"#;
    let kept = json::Reader::parse::<Kept<'_>, _>(text.as_bytes()).expect("kept");
    assert_eq!(kept.lent.into_inner(), r#"{ "a" : [1.0, "\u00e9é"] }"#);
    assert_eq!(common::Text::write(&kept), text);
    for bad in [
        r#"{"id":1,"lent":{"a":01}}"#,
        r#"{"id":1,"lent":"\q"}"#,
        r#"{"id":1,"lent":}"#,
        r#"{"id":1,"lent":[1,]}"#,
        r#"{"id":1}"#,
    ] {
        assert!(
            json::Reader::parse::<Kept<'_>, _>(bad.as_bytes()).is_err(),
            "{bad}"
        );
    }
    let foul = b"{\"id\":1,\"lent\":\"\xff\"}";
    assert!(json::Reader::parse::<Kept<'_>, _>(foul).is_err());
}

#[test]
fn boxed() {
    #[derive(Debug, PartialEq, sark::Decode)]
    struct Held {
        size: Box<u8>,
        note: Box<Option<u8>>,
    }
    let held = |note| Held {
        size: Box::new(1),
        note: Box::new(note),
    };
    assert_eq!(parse::<Held>(r#"{"size":1}"#), Ok(held(None)));
    assert_eq!(parse::<Held>(r#"{"note":2,"size":1}"#), Ok(held(Some(2))));
    assert_eq!(
        parse::<Held>("{}"),
        Err((request::Invalid::Missing, Some("size")))
    );
}

#[test]
fn guard() {
    use sark::json::Error;
    #[derive(Debug, PartialEq, sark::Decode)]
    struct Answer {
        accepted: bool,
        signature: Result<u8, Error>,
        note: Result<Option<String>, Error>,
    }
    for (text, sig, cause) in [
        (r#"{"accepted":true,"signature":7}"#, Some(7), None),
        (
            r#"{"accepted":true,"signature": 7 ,"note":null}"#,
            Some(7),
            None,
        ),
        (
            r#"{"accepted":true,"signature":"x"}"#,
            None,
            Some(request::Invalid::Type),
        ),
        (
            r#"{"accepted":true,"signature":1.0}"#,
            None,
            Some(request::Invalid::Type),
        ),
        (
            r#"{"accepted":true,"signature":{"a":[1]}}"#,
            None,
            Some(request::Invalid::Type),
        ),
        (
            r#"{"signature":256,"accepted":true}"#,
            None,
            Some(request::Invalid::Range),
        ),
    ] {
        let answer = parse::<Answer>(text).expect(text);
        assert!(answer.accepted);
        assert_eq!(answer.note, Ok(None));
        assert_eq!(answer.signature.as_ref().ok().copied(), sig, "{text}");
        let told = answer.signature.err().map(|error| error.cause);
        assert_eq!(told, cause, "{text}");
    }
    for bad in [
        r#"{"accepted":true,"signature":01}"#,
        r#"{"accepted":true,"signature":"x}"#,
        r#"{"accepted":true}"#,
    ] {
        assert!(parse::<Answer>(bad).is_err(), "{bad}");
    }
}

#[test]
fn said() {
    #[derive(Debug, PartialEq, sark::Decode, sark::Encode)]
    #[json(tag = "type", name = "b\"et", case = "camelCase")]
    struct Bet {
        bet_id: u8,
        part: Option<u8>,
    }
    #[derive(Debug, PartialEq, sark::Decode, sark::Encode)]
    struct Slip {
        id: u8,
        #[json(flatten)]
        bet: Bet,
        many: Vec<Bet>,
    }
    let bet = |bet_id| Bet { bet_id, part: None };
    assert_eq!(
        Bet::both(r#"{"type":"b\"et","betId":7,"part":null}"#),
        bet(7)
    );
    assert_eq!(
        Slip::both(
            r#"{"id":1,"type":"b\"et","betId":7,"part":null,"many":[{"type":"b\"et","betId":8,"part":null}]}"#
        ),
        Slip {
            id: 1,
            bet: bet(7),
            many: vec![bet(8)],
        }
    );
    for text in [
        r#"{"betId":7,"type":"b\u0022et"}"#,
        r#"{ "type" : "b\"et" , "betId" : 7 }"#,
        r#"{"x":{"type":1},"betId":7,"type":"b\"et"}"#,
    ] {
        assert_eq!(parse::<Bet>(text), Ok(bet(7)), "{text}");
    }
    for (bad, cause) in [
        (r#"{"betId":7}"#, request::Invalid::Missing),
        (r#"{"type":"bet","betId":7}"#, request::Invalid::Unknown),
        (r#"{"type":7,"betId":7}"#, request::Invalid::Type),
        (
            r#"{"type":"b\"et","betId":7,"type":"b\"et"}"#,
            request::Invalid::Twice,
        ),
    ] {
        assert_eq!(parse::<Bet>(bad), Err((cause, Some("type"))), "{bad}");
    }
}

#[test]
fn never() {
    #[derive(Debug, PartialEq, sark::Decode, sark::Encode)]
    struct Never {
        #[json(null = false, omit)]
        some: Option<u8>,
        #[json(missing = false)]
        told: Option<u8>,
        either: Option<u8>,
    }
    let want = Never {
        some: None,
        told: None,
        either: None,
    };
    for text in [r#"{"told":null}"#, r#"{"told":null,"either":null}"#] {
        assert_eq!(parse::<Never>(text).as_ref(), Ok(&want), "{text}");
    }
    assert_eq!(common::Text::write(&want), r#"{"told":null,"either":null}"#);
    for (bad, cause, name) in [
        (r#"{"some":null,"told":1}"#, request::Invalid::Type, "some"),
        (r#"{"told":1,"some":null}"#, request::Invalid::Type, "some"),
        (r#"{"some":1}"#, request::Invalid::Missing, "told"),
        ("{}", request::Invalid::Missing, "told"),
    ] {
        assert_eq!(parse::<Never>(bad), Err((cause, Some(name))), "{bad}");
    }
}
