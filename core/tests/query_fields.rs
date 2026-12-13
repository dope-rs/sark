pub mod common;

use common::requests::Schema;
use sark_core::request::field::NumberError;

#[test]
fn signed_binding_errors() {
    Schema::try_values::<Result<i64, NumberError>>(&[
        b"n=+42",
        b"n=-",
        b"n=-9223372036854775808",
        b"n=9223372036854775808",
        b"n=9223372036854775808\xff",
    ])
    .expect("i64 query ranges");
    Schema::try_values::<Result<i32, NumberError>>(&[
        b"n=-2147483648",
        b"n=-2147483649",
        b"n=+2147483647",
        b"n=+2147483648",
        b"n=2147483648x",
        b"n=2147483649x",
        b"n=2147483649\xff",
    ])
    .expect("i32 query ranges");
}
