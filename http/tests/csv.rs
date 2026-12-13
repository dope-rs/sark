pub mod common;

use common::framing::{Framing, INVALID_CONNECTION_LINE, POST_FIELDS};
use dope_test::alloc::Tracker;
use sark_http::{
    field::head::{self, Flags, headers::Known},
    h1::{
        field::{self, expect::Decision},
        framing::Admission,
        head::{
            line::Version,
            request::{Coding, Fields},
        },
    },
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn retains_empty_members() {
    let framed = Fields::from_headers(POST_FIELDS).expect("framed POST");
    for (known, value) in [
        (Known::Connection, b"keep-alive, close".as_slice()),
        (Known::Expect, b"100-continue"),
        (Known::AcceptEncoding, b"br, GZIP;q=1"),
    ] {
        let bare = [value, b"\r\n"].concat();
        let padded = [b" ,\t,, ", value, b" ,\t, \r\n"].concat();
        for (raw, start, end, present) in [
            (bare.as_slice(), 0, value.len(), true),
            (&padded, 1, padded.len() - 3, true),
            (b"\r\n", 0, 0, false),
            (b" \t,, ,\t \r\n", 2, 6, false),
        ] {
            let mut scan = framed;
            let mut flags = Flags::default();
            let bounds = known
                .scan_line(&mut scan, &mut flags, raw, Version::Eleven)
                .expect("field syntax")
                .expect("complete field");
            assert_eq!(
                (bounds.tail(), bounds.start(), bounds.end()),
                (raw.len() - 2, start, end),
                "field {raw:?}"
            );
            let conn = scan.routing.connection();
            let active = present && known == Known::Connection;
            assert_eq!(conn.is_keep(), active);
            assert_eq!(conn.is_close(), active);
            let decision = scan.admit(b"POST", b"/").map(Admission::expectation);
            if present {
                assert_eq!(
                    scan.message.coding() == Coding::Gzip,
                    known == Known::AcceptEncoding
                );
                assert_eq!(
                    decision.map(Decision::is_continue),
                    Ok(known == Known::Expect)
                );
            } else {
                assert!(flags == Flags::default());
                assert!(scan.message.coding() == Coding::Plain);
                assert_eq!(decision, Ok(Decision::None));
            }
        }
    }
}

#[test]
fn waits_for_complete_line() {
    let framed = Fields::from_headers(POST_FIELDS).expect("framed POST");
    for (known, line) in [
        (Known::Connection, b" , close, keep-alive, \r\n".as_slice()),
        (Known::Expect, b" , 100-continue, \r\n"),
        (Known::AcceptEncoding, b" , gzip, br, \r\n"),
    ] {
        let mut scan = Fields::default();
        let mut flags = Flags::default();
        let (result, activity) =
            Tracker::measure(|| known.scan_line(&mut scan, &mut flags, line, Version::Eleven));
        result.expect("field syntax").expect("complete field");
        assert_eq!(activity, [0; 4]);

        let value = &line[..line.len() - 2];
        let partial = (0..line.len()).map(|end| (&line[..end], Ok(None)));
        let invalid = [b"\n".as_slice(), b"\rX", b"\r\r\n"].map(|suffix| [value, suffix].concat());
        let errors = invalid
            .iter()
            .map(|raw| (raw.as_slice(), Err(head::Error::Value)));
        for (raw, expected) in partial.chain(errors) {
            let mut scan = framed;
            let mut flags = Flags::default();
            assert!(
                known.scan_line(&mut scan, &mut flags, raw, Version::Eleven) == expected,
                "field {raw:?}"
            );
            assert!(flags == Flags::default());
            assert!(scan.message.coding() == Coding::Plain);
            assert!(!scan.routing.connection().is_close());
            assert!(!scan.routing.connection().is_keep());
            assert_eq!(
                scan.admit(b"POST", b"/").map(Admission::expectation),
                Ok(Decision::None)
            );
        }
    }
}

#[test]
fn retains_error_offset() {
    let mut scan = Fields::default();
    let mut flags = Flags::default();
    let expected = Some(head::Error::Connection(field::TokenError {
        index: 5,
        byte: b'/',
    }));
    assert_eq!(
        Known::Connection
            .scan_line(
                &mut scan,
                &mut flags,
                INVALID_CONNECTION_LINE,
                Version::Eleven
            )
            .err(),
        expected
    );
    let value = &INVALID_CONNECTION_LINE[2..INVALID_CONNECTION_LINE.len() - 4];
    assert_eq!(
        Known::Connection
            .apply(&mut scan, &mut flags, value, Version::Eleven)
            .err(),
        expected
    );
}
