use sark_core::http::field::metadata::block::{Connect, Gate, Kind, Response, Validation, Version};

pub const H2_REQUEST: Gate = Gate::new(Kind::Initial, Connect::Disabled, Version::Two);
pub const H2_RESPONSE: Gate<Response> = Gate::new(Kind::Initial, Connect::Disabled, Version::Two);

pub const PATH_VALUES: &[(&[u8], Validation)] = &[
    (b"x", Validation::Malformed),
    (b"/a#frag", Validation::Malformed),
    (b"/%", Validation::Malformed),
    (b"/%2", Validation::Malformed),
    (b"/%xz", Validation::Malformed),
    (b"/a b", Validation::Malformed),
    (b"/a\tb", Validation::Malformed),
    (b"/", Validation::Valid),
    (b"//authority/path", Validation::Valid),
    (b"/a%23frag?x=%25&y=?", Validation::Valid),
    (b"*", Validation::Valid),
];
pub const LENGTH_INVALID: &[&[&[u8]]] = &[
    &[b""],
    &[b"+5"],
    &[b"5x"],
    &[b"5 5"],
    &[b"5\t5"],
    &[b",5"],
    &[b"5,"],
    &[b"5,,5"],
    &[b"18446744073709551616"],
    &[b"5, 9"],
    &[b"5", b"9"],
];
