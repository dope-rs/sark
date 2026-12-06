pub mod common;

use common::wire::scan::{LANE_OFFSETS, LENGTHS, STARTS};
use sark_http::field::scan::{
    Bytes,
    Outcome::{Found, Invalid, Partial},
};

#[test]
fn classifies_lane_octets() {
    for &len in LENGTHS {
        let mut line = vec![b'a'; len];
        line.extend_from_slice(b"\r\n");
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
                let field = Bytes::new(&line);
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
    }
}

#[test]
fn resumes_at_offset() {
    for &len in LENGTHS {
        let mut line = vec![b'a'; len];
        line.extend_from_slice(b"\r\n\x7f");
        for &start in STARTS {
            if start > len {
                continue;
            }
            if start > 0 {
                line[start - 1] = 0x7f;
            }
            assert!(Bytes::new(&line[..len]).name(start) == Partial);
            assert!(Bytes::new(&line[..len + 1]).value(start) == Partial);
            let field = Bytes::new(&line);
            assert!(field.name(start) == Found((len, b'\r')));
            assert!(field.value(start) == Found(len));
            line[len] = 0x7f;
            let field = Bytes::new(&line);
            assert!(
                field.name(start)
                    == Invalid {
                        offset: len,
                        actual: 0x7f
                    }
            );
            assert!(
                field.value(start)
                    == Invalid {
                        offset: len,
                        actual: 0x7f
                    }
            );
            line[len] = b'\r';
            if start > 0 {
                line[start - 1] = b'a';
            }
        }
    }
    let field = Bytes::new(b"a\r\n");
    assert!(field.name(4) == Partial);
    assert!(field.value(4) == Partial);
}
