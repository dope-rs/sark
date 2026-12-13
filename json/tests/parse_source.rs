pub mod common;

use common::{Bytes as _, encode::Quoted};
use dope_test::alloc::Tracker;
use o3::buffer::storage::Shared;
use sark_json::{
    Source, Token,
    parsing::Depth,
    writing::{TrySize, Write as _},
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn frame_storage() {
    for (input, expected, escaped) in [
        (br#""alpha","tail""#.as_slice(), b"alpha".as_slice(), false),
        (
            br#""a\"b\\c\/d\b\f\n\r\t","tail""#,
            b"a\"b\\c/d\x08\x0c\n\r\t",
            true,
        ),
    ] {
        let mut end = 0;
        let (frame, (allocs, _)) = Tracker::usage(|| input.frame(&mut end));
        let frame = frame.expect("borrowed frame");
        assert_eq!(frame.as_slice(), expected);
        assert_eq!(&input[end..], br#","tail""#);
        assert_eq!(allocs, usize::from(escaped));
        assert_eq!(frame.as_slice().is_within(input), !escaped);

        let owner = Shared::try_copy(input).expect("owned input");
        let mut pos = 0;
        let (frame, (allocs, _)) = Tracker::usage(|| Source::frame(&owner, &mut pos));
        let frame = frame.expect("retained frame");
        assert_eq!(frame.as_slice(), expected);
        assert_eq!((pos, allocs), (end, usize::from(escaped)));
        if escaped {
            assert!(!frame.as_slice().is_within(owner.as_ref()));
        } else {
            assert_eq!(frame.as_ptr(), owner.as_ref()[1..].as_ptr());
        }
        drop(owner);
        assert_eq!(frame.as_slice(), expected);
    }
}

#[test]
fn string_word_lanes() {
    for value in ('\0'..='\u{7f}').chain([
        '\u{80}',
        '\u{7ff}',
        '\u{800}',
        '\u{ffff}',
        '\u{10000}',
        '\u{10ffff}',
    ]) {
        let parse = matches!(
            value,
            '\0' | ' ' | '\u{7f}' | '"' | '\\' | '\n' | '\u{80}' | '\u{800}' | '\u{10000}'
        );
        for offset in 0..24 {
            let Quoted { plain, wire } = Quoted::new(value, offset);
            let mut output = Vec::new();
            assert!(output.put_str(&plain).is_ok());
            assert_eq!(output, wire);
            assert_eq!(plain.try_size().expect("size"), output.len());

            if parse {
                let input = wire.as_slice();
                let mut pos = 0;
                let frame = Source::frame(input, &mut pos).expect("string");
                assert_eq!(frame.as_slice(), plain.as_bytes());
                assert_eq!(pos, input.len());
                if value >= ' ' && !matches!(value, '"' | '\\') {
                    assert_eq!(frame.as_slice().as_ptr(), input[1..].as_ptr());
                }
            }
        }
    }
}

#[test]
fn string_word_boundaries() {
    let Quoted { plain, mut wire } = Quoted::new('a', 0);
    for offset in 0..24 {
        for byte in (0..0x20).chain(0x80..=u8::MAX).chain(*b"\\") {
            wire[1 + offset] = byte;
            let mut pos = 0;
            assert!(matches!(
                Source::frame(wire.as_slice(), &mut pos),
                Err(sark_json::Error::Invalid)
            ));
            assert_eq!(pos, 0);
        }

        wire[1 + offset] = b'"';
        let input = wire.as_slice();
        let mut pos = 0;
        let frame = Source::frame(input, &mut pos).expect("closing quote");
        assert_eq!(frame.as_slice(), &plain.as_bytes()[..offset]);
        assert_eq!(frame.as_slice().as_ptr(), input[1..].as_ptr());
        assert_eq!(pos, offset + 2);
        wire[1 + offset] = b'a';
    }

    let mut pos = 0;
    assert!(matches!(
        Source::frame(common::decode::INTERRUPTED_UTF8, &mut pos),
        Err(sark_json::Error::Invalid)
    ));
    assert_eq!(pos, 0);
}

#[test]
fn frames_keep_bounds() {
    let plain: &[u8] = br#""alpha",next"#;
    let mut ppos = 0;
    let pframe = Source::frame_plain(plain, &mut ppos).expect("plain frame");
    assert_eq!(pframe, b"alpha");
    assert_eq!(ppos, 7);
}

#[test]
fn errors_keep_offsets() {
    let invalid: &[u8] = br#""a\uZZZZ",next"#;
    let mut pos = 0;
    assert!(Source::frame(invalid, &mut pos).is_err());
    assert_eq!(pos, 0);

    let plain: &[u8] = br#""a\"b",next"#;
    let mut pos = 0;
    assert!(Source::frame_plain(plain, &mut pos).is_err());
    assert_eq!(pos, 6);
}

#[test]
fn inline_capacity() {
    let plain = br#""abc",next"#;
    let mut pos = 0;
    let token = Token::<3>::plain((&plain[..], &mut pos)).expect("inline plain");
    assert_eq!(token.as_slice(), b"abc");
    assert_eq!(pos, 5);

    let overflow = br#""abcd",next"#;
    let mut pos = 0;
    assert!(matches!(
        Token::<3>::plain((&overflow[..], &mut pos)),
        Err(sark_json::Error::Token(error)) if {
            let (required, available) = error.into_parts();
            required.get() == 4 && available == 3
        }
    ));
    assert_eq!(pos, 0);

    let raw = b"123,next";
    for input in [raw, b"[1],next"] {
        let mut pos = 0;
        let token = Token::<3>::raw((input.as_slice(), &mut pos, Depth::ROOT)).expect("inline raw");
        assert_eq!(token.as_slice(), &input[..3]);
        assert_eq!(pos, 3);
    }

    let mut pos = 0;
    assert!(matches!(
        Token::<3>::raw((b"[12]".as_slice(), &mut pos, Depth::ROOT)),
        Err(sark_json::Error::Token(error)) if {
            let (required, available) = error.into_parts();
            required.get() == 4 && available == 3
        }
    ));
    assert_eq!(pos, 0);

    let mut beyond = raw.len() + 1;
    assert!(Token::<3>::raw((&raw[..], &mut beyond, Depth::ROOT)).is_err());
    assert_eq!(beyond, raw.len() + 1);
}
