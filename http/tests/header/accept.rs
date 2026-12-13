use crate::common::framing::ENCODING_QUALITY;
use sark_http::{
    field::head::{self, Flags, Qualities, headers::Known},
    h1::head::{
        line::Version,
        request::{Coding, Fields},
    },
};

#[test]
fn rejects_literal_controls() {
    for (known, raw) in [
        (Known::Connection, b"keep\ralive\r\n".as_slice()),
        (Known::Expect, b"100\rcontinue\r\n".as_slice()),
        (Known::Expect, b"\x11\x10\x10-continue\r\n".as_slice()),
    ] {
        assert!(
            known
                .scan_line(
                    &mut Fields::default(),
                    &mut Flags::default(),
                    raw,
                    Version::Eleven
                )
                .is_err()
        );
    }
}

#[test]
fn gzip_quality() {
    let encoding = Known::AcceptEncoding;
    let pending = Err(None);
    let control = Err(Some(head::Error::Value));
    for (line, expected) in [
        (b"gzip, br\r\n".as_slice(), Ok(true)),
        (b",\tGZip ; Q=0.001 \t, ,br,,\r\n", Ok(true)),
        (b"br\r\n", Ok(false)),
        (b"gzip;q=1.0, deflate;q=0.5\r\n", Ok(true)),
        (b"gzip;q=0\r\n", Ok(false)),
        (b"gzip; Q=0.000\r\n", Ok(false)),
        (b"gzip;q=0.001\r\n", Ok(true)),
        (b"gzip;q=1.000\r\n", Ok(true)),
        (b"*;q=0.5\r\n", Ok(true)),
        (b"gzip;q=0, *;q=1\r\n", Ok(false)),
        (b"*;q=0, gzip;q=1\r\n", Ok(true)),
        (b"gzip;\0\r\n", control),
        (b"gzip;q=1.001\r\n", pending),
        (b"gzip;q=0.0001\r\n", pending),
        (b"gzip, ;q=1\r\n", pending),
        (b"gzip;q=0.1 br\r\n", pending),
        (b"gzip;q=2\r\n", pending),
        (b"gzip;\x7f\r\n", control),
    ] {
        let raw = &line[..line.len() - 2];
        let mut fields = Fields::default();
        let mut flags = Flags::default();
        if let Err(error) = expected {
            assert_eq!(
                sark_http::field::Value::try_bytes(raw).is_ok(),
                error.is_none()
            );
            let partial = &line[..line.len() - 1];
            let found = encoding.scan_line(&mut fields, &mut flags, partial, Version::Eleven);
            assert!(found == error.map_or(Ok(None), Err));
        }
        let found = encoding.scan_line(&mut fields, &mut flags, line, Version::Eleven);
        if let Ok(gzip) = expected {
            found.expect("line").expect("complete");
            assert_eq!(fields.message.coding().allows_gzip(), gzip);
            let mut fresh = Fields::default();
            encoding
                .apply(&mut fresh, &mut Flags::default(), raw, Version::Eleven)
                .expect("quality");
            assert_eq!(fresh.message.coding().allows_gzip(), gzip);
        } else {
            assert!(found == Err(head::Error::Value));
            assert!(flags == Flags::default());
            assert!(fields.message.coding() == Coding::Plain);
        }
    }
}

#[test]
fn retains_line_exclusions() {
    assert!(Fields::default().message.coding() == Coding::Plain);
    let cases: &[(&[&[u8]], Coding)] = &[
        (&[b"*;q=0", b"identity;q=1", b"gzip;q=1"], Coding::Gzip),
        (&[b"gzip;q=1", b"identity;q=1", b"*;q=0"], Coding::Gzip),
        (
            &[b"identity;q=0", b"identity;q=1", b"gzip;q=1"],
            Coding::GzipOnly,
        ),
        (&[b"identity;q=0", b"gzip;q=0"], Coding::Refused),
        (&[b"gzip;q=0", b"*;q=1", b"gzip;q=1"], Coding::Plain),
        (&[b"*;q=1", b"gzip;q=1", b"gzip;q=0"], Coding::Plain),
    ];
    for &(values, expected) in cases {
        let mut fields = Fields::default();
        let mut flags = Flags::default();
        for &value in values {
            Known::AcceptEncoding
                .apply(&mut fields, &mut flags, value, Version::Eleven)
                .expect("field");
        }
        assert!(fields.message.coding() == expected, "{values:?}");
    }
}

#[test]
fn retains_encoding_quality() {
    let mut encoding = Qualities::default();
    for (raw, expected) in ENCODING_QUALITY {
        encoding.append(Qualities::try_parse(raw).expect("encoding"));
        assert_eq!(
            [encoding.br(), encoding.gzip(), encoding.identity()],
            expected
        );
    }
}
