use sark_core::request::field::{NumberError, Value};
use sark_http::request::query::Entries;

#[test]
fn signed_binding_errors() {
    type Signed = Result<i64, NumberError>;

    for field in [
        b"n=+42".as_slice(),
        b"n=-",
        b"n=-9223372036854775808",
        b"n=9223372036854775808",
        b"n=9223372036854775808\xff",
    ] {
        let mut entries = Entries::try_new(field, 0..field.len()).expect("query range");
        assert_eq!(
            Signed::take_query::<true, _, _, _>(entries.field(1)),
            Signed::parse(&field[2..], 2..field.len()),
        );
    }

    type Narrow = Result<i32, NumberError>;

    for field in [
        b"n=-2147483648".as_slice(),
        b"n=-2147483649",
        b"n=+2147483647",
        b"n=+2147483648",
        b"n=2147483648x",
        b"n=2147483649x",
        b"n=2147483649\xff",
    ] {
        let mut entries = Entries::try_new(field, 0..field.len()).expect("query range");
        assert_eq!(
            Narrow::take_query::<true, _, _, _>(entries.field(1)),
            Narrow::parse(&field[2..], 2..field.len()),
        );
    }
}
