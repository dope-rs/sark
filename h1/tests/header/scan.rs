use crate::common::http::scan::{LANE_OFFSETS, LENGTHS, STARTS};
use sark_core::http::field::{
    head::{Flags, MAX_HEADER_LINE_BYTES},
    scan::{
        Bytes,
        Outcome::{Found, Invalid, Partial},
    },
};
use sark_core::http::h1::{
    field::{Cursor, Progress, syntax},
    head::{self, line::Version, request::Fields},
};
use std::convert::Infallible;

fn try_scan(
    wire: &[u8],
    cursor: &mut Cursor,
) -> Result<Option<usize>, head::Error<Infallible, Infallible>> {
    cursor
        .scan::<(), (), false>(
            &mut (),
            &mut (),
            &mut Fields::default(),
            &mut Flags::default(),
            wire,
            Version::Eleven,
        )
        .map(|end| end.map(|end| end.wire_len().get() as usize))
}

#[test]
fn field_limits() {
    let mut empty = Cursor::fields(0);
    assert_eq!(try_scan(b"\r\n", &mut empty).expect("blank"), Some(2));
    std::assert_matches!(
        try_scan(b"Host: example.com\r\n\r\n", &mut empty),
        Err(head::Error::Fields {
            actual: 1,
            limit: 0
        })
    );
    let mut full = Cursor::fields(1);
    assert_eq!(try_scan(b"X: a\r\n\r", &mut full).expect("split end"), None);
    assert!(matches!(
        full.read(&mut &b"\n"[..]),
        Ok(Progress::End(end)) if end.wire_len().get() == 8
    ));
    let mut extra = Cursor::fields(1);
    assert_eq!(
        try_scan(b"X: a\r\nY: b\r", &mut extra).expect("split field"),
        None
    );
    assert!(matches!(
        extra.read(&mut &b"\n"[..]),
        Err(syntax::Error::TooMany)
    ));
    let end = MAX_HEADER_LINE_BYTES + 24;
    let mut block = vec![b'a'; end + 4];
    block[..8].copy_from_slice(b"X-Long: ");
    block[end..].copy_from_slice(b"\r\n\r\n");
    std::assert_matches!(
        try_scan(&block, &mut Cursor::fields(16)),
        Err(head::Error::Limit { observed, limit: MAX_HEADER_LINE_BYTES }) if observed == block.len()
    );
}

#[test]
fn field_after_colon() {
    for name in 1..=20 {
        let mut input = [b'+'; 20 + 19 + 4];
        let wire = &mut input[..name + 19 + 4];
        wire[name] = b':';
        wire[name + 19..].copy_from_slice(b"\r\n\r\n");
        for at in name + 1..name + 19 {
            for byte in [0, b'\t', b'\n', b'\r', b' ', b':', 0x7f, 0x80, 0xff] {
                wire[at] = byte;
                let found = try_scan(wire, &mut Cursor::fields(1));
                match byte {
                    0 | b'\n' | 0x7f => assert!(
                        matches!(found, Err(head::Error::Value { offset, actual }) if offset == at && actual == byte)
                    ),
                    b'\r' => assert!(
                        matches!(found, Err(head::Error::Value { offset, actual }) if offset == at + 1 && actual == wire[offset])
                    ),
                    _ => assert!(found.is_ok_and(|end| end == Some(wire.len()))),
                }
            }
            wire[at] = b'+';
        }
    }
}

#[test]
fn scans_header_lanes() {
    let mut input = [b'a'; LENGTHS[LENGTHS.len() - 1] + 3];
    for &len in LENGTHS {
        let line = &mut input[..len + 2];
        line[len..].copy_from_slice(b"\r\n");
        for at in 0..len {
            if at != len / 2 && at + 1 != len && !LANE_OFFSETS.contains(&at) {
                continue;
            }
            for byte in 0..=u8::MAX {
                line[at] = byte;
                let name = match byte {
                    b':' | b'\r' => Found((at, byte)),
                    _ if byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&byte) => {
                        Found((len, b'\r'))
                    }
                    _ => Invalid {
                        offset: at,
                        actual: byte,
                    },
                };
                let value = match byte {
                    b'\r' => Invalid {
                        offset: at + 1,
                        actual: line[at + 1],
                    },
                    b'\t' | 0x20..=0x7e | 0x80..=0xff => Found(len),
                    _ => Invalid {
                        offset: at,
                        actual: byte,
                    },
                };
                let field = Bytes::new(line);
                assert!(
                    field.name(0) == name,
                    "name len={len} at={at} byte={byte:#x}"
                );
                assert!(
                    field.value(0) == value,
                    "value len={len} at={at} byte={byte:#x}"
                );
            }
            line[at] = b'a';
        }
        let line = &mut input[..len + 3];
        line[len + 2] = 0x7f;
        for &start in STARTS {
            if start > len {
                continue;
            }
            if start > 0 {
                line[start - 1] = 0x7f;
            }
            assert!(Bytes::new(&line[..len]).name(start) == Partial);
            assert!(Bytes::new(&line[..len + 1]).value(start) == Partial);
            let field = Bytes::new(line);
            assert!(field.name(start) == Found((len, b'\r')));
            assert!(field.value(start) == Found(len));
            line[len] = 0x7f;
            let field = Bytes::new(line);
            assert!(matches!(field.name(start), Invalid { offset, actual: 0x7f } if offset == len));
            assert!(
                matches!(field.value(start), Invalid { offset, actual: 0x7f } if offset == len)
            );
            line[len] = b'\r';
            if start > 0 {
                line[start - 1] = b'a';
            }
        }
        line[len..].fill(b'a');
    }
    let field = Bytes::new(b"a\r\n");
    assert!(field.name(4) == Partial);
    assert!(field.value(4) == Partial);
}
