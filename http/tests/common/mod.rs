use std::ops::Range;

pub mod wire;

pub mod framing;

pub mod response;

pub mod head;

pub mod uri;

pub mod connect;
pub mod field;

pub const QUERY_BYTES: &[u8] = b"..a=1&&flag&n=x=y&=empty&tail=&bare&..";
pub const QUERY_FIELDS: &[[(&[u8], Range<usize>); 2]] = &[
    [(b"a", 2..3), (b"1", 4..5)],
    [(b"flag", 7..11), (b"", 11..11)],
    [(b"n", 12..13), (b"x=y", 14..17)],
    [(b"", 18..18), (b"empty", 19..24)],
    [(b"tail", 25..29), (b"", 30..30)],
    [(b"bare", 31..35), (b"", 35..35)],
];
