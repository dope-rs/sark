// Our derives must emit no unnecessary qualifications.
#![deny(unused_qualifications)]

pub mod common;

use crate::common::Text as _;
use o3::data::{self, bytes::text};
use sark::{json, request};

#[derive(Clone, Copy, Debug, PartialEq)]
struct Price(i64);

impl From<&Price> for text::Str<Vec<u8>> {
    fn from(price: &Price) -> Self {
        let text = format!("{}.{:02}", price.0 / 100, price.0 % 100);
        Self::new(text.into_bytes()).expect("text")
    }
}

impl TryFrom<text::Str<&[u8]>> for Price {
    type Error = ();

    fn try_from(text: text::Str<&[u8]>) -> Result<Self, ()> {
        let text: &str = text.as_ref();
        let (whole, part) = text.split_once('.').ok_or(())?;
        let whole: i64 = whole.parse().map_err(|_whole| ())?;
        let part: i64 = part.parse().map_err(|_part| ())?;
        Ok(Self(whole * 100 + part))
    }
}

#[test]
fn nested() {
    #[derive(sark::Encode, sark::Decode)]
    struct Depth {
        #[json(name = "u")]
        id: u64,
        #[json(name = "b")]
        bids: Vec<(Price, Price)>,
        #[json(name = "a")]
        asks: Vec<(Price, Price)>,
    }
    Depth::both(r#"{"u":9007199254,"b":[["71428.50","3.12"],["71428.40","0.04"]],"a":[]}"#);
    #[derive(sark::Encode, sark::Decode)]
    struct All {
        pair: [Price; 2],
        held: Box<Price>,
        some: Option<Vec<Price>>,
        none: Vec<Option<Price>>,
        deep: Vec<Vec<Price>>,
        first: (Price, u8),
        last: (u8, String, Price),
        four: (u8, Option<Price>, bool, [Price; 1]),
        one: (Price,),
        plain: (u8, Vec<u8>),
    }
    All::both(concat!(
        r#"{"pair":["1.00","2.00"],"held":"3.00","some":["4.00"],"none":[null,"5.00"],"#,
        r#""deep":[["6.00"],[]],"first":["7.00",7],"last":[8,"b","8.00"],"#,
        r#""four":[9,null,true,["9.00"]],"one":["1.25"],"plain":[1,[2,3]]}"#
    ));
    for (bad, at, cause) in [
        (r#"["71428.50"]"#, 12, request::Invalid::Type),
        (r#"["1.0","2.0","3.0"]"#, 13, request::Invalid::Long),
        ("[71428.50,3.12]", 1, request::Invalid::Type),
        (r#"["1.0",3.12]"#, 7, request::Invalid::Type),
    ] {
        let text = format!(r#"{{"u":1,"b":[["1.0","2.0"],{bad}],"a":[]}}"#);
        let error = json::Reader::parse::<Depth, _>(text.as_bytes())
            .err()
            .expect(bad);
        let from = text.find(bad).expect("place");
        assert_eq!(
            (error.name, error.cause, error.at),
            (Some("b"), cause, from + at),
            "{bad}"
        );
    }
}

/// a part with a way of its own may stand in any place of a tuple, however long that is
#[test]
fn eight() {
    type Seven = (u8, u8, u8, (u8, Price), u8, u8, u8);
    type Eight = (u8, String, bool, Option<u8>, [u8; 1], Vec<u8>, (u8,), Price);
    #[derive(sark::Encode, sark::Decode)]
    struct All {
        five: (u8, u8, u8, u8, Price),
        six: (Price, u8, Option<Price>, u8, u8, u8),
        seven: Vec<Seven>,
        eight: Eight,
        plain: (u8, u8, u8, u8, u8, u8, u8, (u8, u8)),
    }
    All::both(concat!(
        r#"{"five":[1,2,3,4,"5.00"],"six":["1.00",2,null,4,5,6],"#,
        r#""seven":[[1,2,3,[4,"4.00"],5,6,7]],"#,
        r#""eight":[1,"b",true,null,[5],[6],[7],"8.00"],"plain":[1,2,3,4,5,6,7,[8,9]]}"#
    ));
    for (bad, at) in [
        ("[1,2,3,4]", 9),
        ("[1,2,3,4,5,6]", 11),
        ("[1,2,3,4,null]", 9),
    ] {
        let read = json::Reader::parse::<(u8, u8, u8, u8, u8), _>(bad.as_bytes());
        assert_eq!(read.err().map(|error| error.at), Some(at), "{bad}");
    }
}

struct Held<T>(T);

impl<M, T: sark::Encode<M>> sark::Encode<M> for Held<T> {
    fn encode(&self, out: &mut json::Writer<'_>) {
        self.0.encode(out);
    }
}

impl<'a, M, T: sark::Decode<'a, M>> sark::Decode<'a, M> for Held<T> {
    fn decode(from: &mut json::Reader<'a>) -> Result<Self, json::Error> {
        T::decode(from).map(Self)
    }
}

/// what an application wraps around any value is written and read as that is
#[test]
fn wrapped() {
    fn plain<T: sark::Encode + ?Sized>(value: &T) -> String {
        json::Writer::text(value).expect("text")
    }
    let text = r#"["1.25",null]"#;
    let list = json::Reader::parse::<Vec<Option<Held<Price>>>, _>(text.as_bytes()).expect(text);
    assert_eq!(common::Text::write(&list), text);
    let pair = json::Reader::parse::<Held<(u8, Held<Price>)>, _>(br#"[1,"2.50"]"#).expect("pair");
    assert_eq!(common::Text::write(&pair), r#"[1,"2.50"]"#);
    assert_eq!(plain(&vec![Some(Held(1)), None]), "[1,null]");
    assert_eq!(plain(&(Held("a"), Box::new([2]), &3)), r#"["a",[2],3]"#);
}

#[derive(Debug, PartialEq, sark::Encode, sark::Decode)]
struct Book {
    #[json(name = "u")]
    id: u64,
    #[json(name = "b")]
    bids: Vec<(data::Decimal<i64, 8>, data::Decimal<i64, 8>)>,
}

#[test]
fn decimals() {
    let text =
        r#"{"u":7,"b":[["71428.50","3.120"],[71428.4,-0.004],["\u0031.5",1e2], [ 0 , "-7" ]]}"#;
    let book = json::Reader::parse::<Book, _>(text.as_bytes()).expect("book");
    let bids = [
        (7_142_850_000_000, 312_000_000),
        (7_142_840_000_000, -400_000),
        (150_000_000, 10_000_000_000),
        (0, -700_000_000),
    ];
    assert_eq!(
        book.bids,
        bids.map(|(price, count)| (data::Decimal(price), data::Decimal(count)))
    );
    assert_eq!(
        common::Text::write(&book),
        r#"{"u":7,"b":[[71428.5,3.12],[71428.4,-0.004],[1.5,100],[0,-7]]}"#
    );
    for (bad, cause) in [
        ("1.123456789", request::Invalid::Range),
        (r#""1.123456789""#, request::Invalid::Range),
        ("92233720368.54775808", request::Invalid::Range),
        (r#""1e99""#, request::Invalid::Range),
        (r#""""#, request::Invalid::Type),
        (r#"" 1""#, request::Invalid::Type),
        (r#""1 ""#, request::Invalid::Type),
        (r#""1.5x""#, request::Invalid::Type),
        (r#""NaN""#, request::Invalid::Type),
        ("true", request::Invalid::Type),
        ("null", request::Invalid::Type),
        ("{}", request::Invalid::Type),
        ("[1]", request::Invalid::Type),
        ("01", request::Invalid::Number),
        ("1.", request::Invalid::Number),
        ("-", request::Invalid::Number),
        (r#""1"#, request::Invalid::End),
    ] {
        let text = format!(r#"{{"u":1,"b":[["1.0",{bad}]]}}"#);
        let Err(error) = json::Reader::parse::<Book, _>(text.as_bytes()) else {
            panic!("{bad}");
        };
        let broken = cause.is_broken();
        assert_eq!(error.cause.is_broken(), broken, "{bad} {error:?}");
        assert!(broken || error.cause == cause, "{bad} {error:?}");
        assert!(broken || error.name == Some("b"), "{bad} {error:?}");
    }
}

#[derive(Clone, Copy)]
struct Code(u8);

impl From<&Code> for text::Str<Vec<u8>> {
    fn from(code: &Code) -> Self {
        Self::new(vec![b'a' + code.0, b'"']).expect("text")
    }
}

impl TryFrom<text::Str<&[u8]>> for Code {
    type Error = ();

    fn try_from(text: text::Str<&[u8]>) -> Result<Self, ()> {
        match AsRef::<[u8]>::as_ref(&text) {
            [letter @ b'a'..=b'z', b'"'] => Ok(Self(letter - b'a')),
            _ => Err(()),
        }
    }
}

#[test]
fn words() {
    use sark::json::Number;
    #[derive(sark::Encode, sark::Decode)]
    struct Item {
        code: Code,
        some: Option<Code>,
        none: Option<Code>,
        many: Vec<Code>,
    }
    let item = Item {
        code: Code(0),
        some: Some(Code(1)),
        none: None,
        many: vec![Code(2), Code(3)],
    };
    let encoded = common::Text::write(&item);
    assert_eq!(
        encoded,
        r#"{"code":"a\"","some":"b\"","none":null,"many":["c\"","d\""]}"#
    );
    let back = json::Reader::parse::<Item, _>(encoded.as_bytes()).expect("item");
    assert_eq!(common::Text::write(&back), encoded);
    let short = json::Reader::parse::<Item, _>(br#"{"code":"a\"","many":[]}"#).expect("short");
    assert!(short.some.is_none() && short.many.is_empty());
    for (bad, name) in [
        (r#"{"code":"a","many":[]}"#, "code"),
        (r#"{"code":7,"many":[]}"#, "code"),
        (r#"{"code":"a\"","many":["x"]}"#, "many"),
        (r#"{"many":[]}"#, "code"),
    ] {
        let error = json::Reader::parse::<Item, _>(bad.as_bytes())
            .err()
            .expect(bad);
        assert_eq!((error.name, error.cause.is_broken()), (Some(name), false));
    }
    for text in ["0", "-12.50", "1e400", "123456789012345678901234567890"] {
        let number = json::Reader::parse::<Number<'_>, _>(text.as_bytes()).expect(text);
        assert_eq!(number.as_str(), text);
        assert_eq!(common::Text::write(&number), text);
    }
    for bad in ["01", "1.", "-", "\"1\"", ""] {
        assert!(
            json::Reader::parse::<Number<'_>, _>(bad.as_bytes()).is_err(),
            "{bad}"
        );
    }
}
