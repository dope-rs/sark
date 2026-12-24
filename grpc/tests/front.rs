use dope_manifold::io;
use o3::data::bytes::write;
use prost::{Message as _, bytes, encoding};
use sark::reply;
use std::fmt;

/// numbers of seven bits a byte
#[derive(Clone, PartialEq, prost::Message, sark_grpc::Front)]
struct Slim {
    #[prost(int32, tag = "1")]
    int32: i32,
    #[prost(int64, optional, tag = "2")]
    int64: Option<i64>,
    #[prost(uint32, required, tag = "3")]
    uint32: u32,
    #[prost(uint64, tag = "15")]
    uint64: u64,
    #[prost(sint32, tag = "16")]
    sint32: i32,
    #[prost(sint64, optional, tag = "2047")]
    sint64: Option<i64>,
    #[prost(bool, tag = "2048")]
    on: bool,
    #[prost(uint64, optional, tag = "536870911")]
    last: Option<u64>,
}

/// numbers of four and of eight bytes, and letters
#[derive(Clone, PartialEq, prost::Message, sark_grpc::Front)]
struct Wide {
    #[prost(fixed32, optional, tag = "1")]
    fixed32: Option<u32>,
    #[prost(sfixed32, tag = "16")]
    sfixed32: i32,
    #[prost(double, tag = "8")]
    double: f64,
    #[prost(float, tag = "2047")]
    float: f32,
    #[prost(fixed64, tag = "2048")]
    fixed64: u64,
    #[prost(sfixed64, optional, tag = "300000")]
    sfixed64: Option<i64>,
    #[prost(string, tag = "300001")]
    text: String,
    #[prost(bytes = "vec", tag = "536870911")]
    bytes: Vec<u8>,
}

/// single fields between those that only prost reads
#[derive(Clone, PartialEq, prost::Message, sark_grpc::Front)]
struct Mixed {
    #[prost(string, optional, tag = "1")]
    text: Option<String>,
    #[prost(message, optional, tag = "9")]
    inner: Option<Slim>,
    #[prost(int32, tag = "15")]
    int32: i32,
    #[prost(uint64, repeated, tag = "2048")]
    list: Vec<u64>,
    #[prost(bool, tag = "2049")]
    on: bool,
}

/// a message with values of all sizes
trait Made: prost::Message + sark_grpc::Front + fmt::Debug + Default {
    fn made(dice: &mut dope_test::Dice) -> Self;
}

fn word(dice: &mut dope_test::Dice) -> u64 {
    if dice.is_hit(30) {
        return 0;
    }
    dice.word() >> dice.pick(&[0, 1, 8, 31, 32, 33, 43, 50, 57, 60, 63])
}

fn text(dice: &mut dope_test::Dice) -> String {
    (0..dice.roll(4))
        .map(|_| dice.pick(&["a", "é", "", "long enough for two", "\0"]))
        .collect()
}

impl Made for Slim {
    fn made(dice: &mut dope_test::Dice) -> Self {
        Self {
            int32: word(dice) as i32,
            int64: dice.is_hit(50).then(|| word(dice) as i64),
            uint32: word(dice) as u32,
            uint64: word(dice),
            sint32: word(dice) as i32,
            sint64: dice.is_hit(50).then(|| word(dice) as i64),
            on: dice.is_hit(50),
            last: dice.is_hit(50).then(|| word(dice)),
        }
    }
}

impl Made for Wide {
    fn made(dice: &mut dope_test::Dice) -> Self {
        Self {
            fixed32: dice.is_hit(50).then(|| word(dice) as u32),
            sfixed32: word(dice) as i32,
            double: f64::from_bits(word(dice)),
            float: f32::from_bits(word(dice) as u32),
            fixed64: word(dice),
            sfixed64: dice.is_hit(50).then(|| word(dice) as i64),
            text: text(dice),
            bytes: text(dice).into_bytes(),
        }
    }
}

impl Made for Mixed {
    fn made(dice: &mut dope_test::Dice) -> Self {
        Self {
            text: dice.is_hit(50).then(|| text(dice)),
            inner: dice.is_hit(50).then(|| Slim::made(dice)),
            int32: word(dice) as i32,
            list: (0..dice.roll(4)).map(|_| word(dice)).collect(),
            on: dice.is_hit(50),
        }
    }
}

/// a message of which prost reads no byte and writes none
#[derive(Debug, Default)]
struct Alone<T>(T);

impl<T: sark_grpc::Front> sark_grpc::Front for Alone<T> {
    fn front(&mut self, fields: &mut sark_grpc::Fields<'_>) {
        self.0.front(fields);
    }

    fn fields<S: sark_grpc::Sink>(&self, to: S) -> Result<S::Sent, S> {
        self.0.fields(to)
    }
}

impl<T: Send + Sync> prost::Message for Alone<T> {
    fn encode_raw(&self, _: &mut impl bytes::BufMut) {}

    fn merge_field(
        &mut self,
        _: u32,
        _: encoding::WireType,
        _: &mut impl bytes::Buf,
        _: encoding::DecodeContext,
    ) -> Result<(), prost::DecodeError> {
        u32::decode(&b"\x08"[..]).map(drop)
    }

    fn encoded_len(&self) -> usize {
        0
    }

    fn clear(&mut self) {}
}

/// a wire that says nothing of its own
#[derive(Clone, Copy)]
struct Bare;

impl reply::Plan for Bare {
    const WIRE: reply::Wire = reply::Wire::Two;

    fn front(&self, _: reply::Lead) -> impl write::Phrase + use<> {
        ""
    }

    fn gap(&self, _: reply::Place, _: u64) -> impl write::Phrase + use<> {
        ""
    }

    fn seal(&self, _: &mut reply::Sheet<'_>, _: reply::Lead, _: reply::Seal) {}
}

/// `Known` sends these bytes behind the five that say how many they are
fn sends<T: sark_grpc::Front + prost::Message>(seen: &io::Seen<'_, '_>, value: T, bytes: &[u8]) {
    use sark::reply::{More, Offer, Out, Pen};
    let pen = Pen {
        terms: None,
        press: None,
        carrier: Bare,
        offer: Offer::default(),
        seen,
    };
    let out = Out::new(pen, reply::Sheet::default());
    let sent = <sark_grpc::Known as sark_grpc::Writer<T>>::send(value, out);
    let text = More::from(sent).text.expect("text");
    let [a, b, c, d] = (bytes.len() as u32).to_be_bytes();
    assert_eq!(text.as_ref(), [&[0, a, b, c, d][..], bytes].concat());
}

/// the straight way writes what prost writes, and reads all of it back
fn alone<T: Made>(seen: &io::Seen<'_, '_>, value: T) {
    let bytes = value.encode_to_vec();
    let back = <sark_grpc::Known as sark_grpc::Reader<Alone<T>>>::read(&bytes);
    let back = back.expect("in order");
    assert_eq!(back.0.encode_to_vec(), bytes, "{value:?}");
    sends(seen, Alone(value), &bytes);
}

#[test]
fn flat() {
    use dope_test::{Clock, Turn};
    let turn = Turn::new();
    let pass = turn.pass(Clock::tick(0));
    let seen = &io::Seen::from(&pass);
    let mut dice = dope_test::Dice(0xfeed_f00d);
    for _ in 0..100_000 {
        alone(seen, Slim::made(&mut dice));
        alone(seen, Wide::made(&mut dice));
        let mixed = Mixed::made(&mut dice);
        let bytes = mixed.encode_to_vec();
        sends(seen, mixed, &bytes);
    }
    for bits in 0..64 {
        for more in [0, 1, u64::MAX] {
            alone(
                seen,
                Slim {
                    last: Some((1 << bits) + (more & ((1 << bits) - 1))),
                    ..Slim::default()
                },
            );
        }
    }
    alone(
        seen,
        Wide {
            float: -0.0,
            ..Wide::default()
        },
    );
}

/// both readers take it to the same value, or neither takes it
fn is_taken<T: Made>(bytes: &[u8]) -> bool {
    use sark_grpc::Any;
    let one = <sark_grpc::Known as sark_grpc::Reader<T>>::read(bytes);
    let two = <Any as sark_grpc::Reader<T>>::read(bytes);
    match (&one, &two) {
        (Ok(one), Ok(two)) => {
            assert_eq!(one.encode_to_vec(), two.encode_to_vec(), "{bytes:x?}");
            true
        }
        (Err(_), Err(_)) => false,
        _ => panic!("{one:?} {two:?} {bytes:x?}"),
    }
}

fn compare<T: Made>() {
    const COUNT: usize = 70_000;
    let mut dice = dope_test::Dice(0xdead_beef_cafe);
    let mut good = 0;
    for _ in 0..COUNT {
        let mut bytes = T::made(&mut dice).encode_to_vec();
        assert!(is_taken::<T>(&bytes));
        match dice.roll(5) {
            0 => bytes.truncate(dice.roll(bytes.len() + 1)),
            1 => {
                let more = T::made(&mut dice).encode_to_vec();
                bytes = [more, bytes].concat();
            }
            2 => {
                let at = dice.roll(bytes.len() + 1);
                let part = [&[0x80; 11][..dice.roll(12)], &[dice.word() as u8]].concat();
                bytes.splice(at..at, part);
            }
            _ => {
                for _ in 0..1 + dice.roll(3) {
                    if !bytes.is_empty() {
                        let at = dice.roll(bytes.len());
                        bytes[at] = dice.word() as u8;
                    }
                }
            }
        }
        good += usize::from(is_taken::<T>(&bytes));
    }
    assert!(good > COUNT / 10 && good < COUNT, "{good}");
}

#[test]
fn bent() {
    compare::<Slim>();
    compare::<Wide>();
    compare::<Mixed>();
}
