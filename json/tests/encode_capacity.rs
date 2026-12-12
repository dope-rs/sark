use std::num::NonZero;

use o3::buffer::{
    bytes::window::Snapshot,
    storage::{self, inline},
    write::{self, Init, Sink as _},
};
use sark_json::{
    Plain, Text,
    writing::{TryEncode, Write as _},
};

const ROOM: usize = 96;

#[sark_json::json(encode)]
struct Row<'a> {
    id: u64,
    delta: i64,
    name: &'a [u8],
    #[field(plain)]
    tag: &'a [u8],
    done: bool,
}

enum Case<'a> {
    Unsigned(u64),
    Signed(i64),
    Text(&'a str),
    Plain(&'a str),
    Row(Row<'a>),
}

fn plain(value: &str) -> Plain<&[u8]> {
    Plain::try_new(value.as_bytes())
        .map_err(|error| error.discard())
        .expect("plain")
}

impl TryEncode for Case<'_> {
    fn try_write<W: Init>(&self, out: &mut W) -> Result<(), W::Error> {
        match self {
            Self::Unsigned(value) => out.put_u64(*value),
            Self::Signed(value) => out.put_i64(*value),
            Self::Text(value) => out.put_str(*value),
            Self::Plain(value) => out.put_plain(&plain(value)),
            Self::Row(value) => value.try_write(out),
        }
    }
}

struct Fit<'a, 'b>(&'a Case<'b>, usize);

unsafe impl write::raw::Bounded for Fit<'_, '_> {
    fn limit(&self) -> usize {
        self.1
    }

    fn write<W: Init>(&self, out: &mut W) -> Result<(), W::Error> {
        self.0.try_write(out)
    }
}

#[test]
fn destinations_fit_exactly() {
    let cases = [
        (Case::Unsigned(0), "0"),
        (Case::Unsigned(u64::MAX), "18446744073709551615"),
        (Case::Signed(i64::MIN), "-9223372036854775808"),
        (Case::Text(""), r#""""#),
        (Case::Text("abc"), r#""abc""#),
        (Case::Text("abcdefghijklmnopqrstu"), r#""abcdefghijklmnopqrstu""#),
        (
            Case::Text("a\"bcdefghi\njklmnopqrstuvwxyz\\"),
            r#""a\"bcdefghi\njklmnopqrstuvwxyz\\""#,
        ),
        (Case::Plain(""), r#""""#),
        (Case::Plain("abcdefgh"), r#""abcdefgh""#),
        (
            Case::Row(Row {
                id: u64::MAX,
                delta: i64::MIN,
                name: Text::from("a\"b"),
                tag: plain("xyz"),
                done: true,
            }),
            r#"{"id":18446744073709551615,"delta":-9223372036854775808,"name":"a\"b","tag":"xyz","done":true}"#,
        ),
    ];
    for (case, expected) in cases {
        let expected = expected.as_bytes();
        let len = expected.len();
        let pad = &[b' '; ROOM][..ROOM - len];
        let prefix = |written: &[u8]| expected.starts_with(written) && written.len() < len;

        let mut vector = Vec::with_capacity(len);
        case.try_write(&mut vector).expect("vector");
        assert_eq!((vector.as_slice(), vector.capacity()), (expected, len));

        let mut bytes = [0; ROOM];
        let mut slice = write::raw::Slice::new(&mut bytes[..len]);
        case.try_write(&mut slice).expect("slice");
        assert_eq!(slice.as_ref(), expected);
        slice.try_complete().expect("exact slice");
        let mut slice = write::raw::Slice::new(&mut bytes[..len - 1]);
        assert!(case.try_write(&mut slice).is_err());
        assert!(prefix(slice.as_ref()));

        let mut bytes = [0; ROOM];
        let mut cursor = write::raw::Slice::new(&mut bytes[..len]);
        cursor.bounded(Fit(&case, len)).expect("cursor");
        assert_eq!(cursor.as_ref(), expected);
        let mut cursor = write::raw::Slice::new(&mut bytes[..len - 1]);
        let Err(error) = cursor.bounded(Fit(&case, len)) else {
            panic!("bounded admission");
        };
        let (required, room) = error.into_parts();
        assert_eq!((required.get(), room, cursor.len()), (len, len - 1, 0));

        let mut inline = inline::Bytes::<ROOM, u8>::new();
        inline.write_slice(pad).expect("padding");
        case.try_write(&mut inline).expect("inline");
        assert_eq!((&inline.as_ref()[pad.len()..], inline.available()), (expected, 0));
        let mut inline = inline::Bytes::<ROOM, u8>::new();
        inline.write_slices([pad, b" "]).expect("padding");
        assert!(case.try_write(&mut inline).is_err());
        assert!(prefix(&inline.as_ref()[pad.len() + 1..]));

        let capacity = NonZero::new(ROOM).expect("capacity");
        let mut snapshot = Snapshot::<ROOM>::try_copy(pad, capacity).expect("snapshot");
        case.try_write(&mut snapshot).expect("snapshot");
        assert_eq!(&snapshot.as_ref()[pad.len()..], expected);
        let mut snapshot = Snapshot::<ROOM>::try_copy(pad, capacity).expect("snapshot");
        snapshot.write_slice(b" ").expect("padding");
        assert!(matches!(
            case.try_write(&mut snapshot),
            Err(storage::AllocError::Capacity(_))
        ));
        assert!(prefix(&snapshot.as_ref()[pad.len() + 1..]));
    }
}
