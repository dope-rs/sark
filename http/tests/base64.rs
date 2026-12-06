pub mod common;

use std::ops;

use common::wire::base64::VECTORS;
use o3::buffer::write::Staged;
use sark_http::field::{
    Encode as _,
    base64::{Decoder, Encoded, Encoder, Error},
};

#[test]
fn accepts_padding_forms() {
    for &(raw, plain, padded) in VECTORS {
        for (value, expected) in [(Encoder::new(raw), plain), (Encoder::padded(raw), padded)] {
            let len = value.encoded_len();
            let mut out = Vec::with_capacity(len);
            let mut writer = Staged::try_new(&mut out, len).expect("admitted capacity");
            value.try_write(&mut writer).expect("field emission");
            writer.try_complete().expect("exact field length").commit();
            assert_eq!(out, expected);
            let decoded = Decoder::new(&mut out)
                .decode(0..len, 0)
                .expect("valid vector");
            assert_eq!(&out[..decoded], raw);
        }
    }
}

#[test]
fn decodes_overlaps_safely() {
    let encoded = b"AQIDBAUG";
    for dst in [0, 8, 10] {
        let mut owner = [0xa5; 24];
        owner[8..16].copy_from_slice(encoded);
        assert!(Decoder::new(&mut owner).decode(8..16, dst) == Ok(6));
        assert_eq!(&owner[dst..dst + 6], &[1, 2, 3, 4, 5, 6]);
    }
}

#[test]
fn matches_all_overlaps() {
    for raw_len in (0..=96).chain([256]) {
        let raw = (0..raw_len)
            .map(|index| (index * 37 % 256) as u8)
            .collect::<Vec<_>>();
        for encoder in [Encoder::new(&raw), Encoder::padded(&raw)] {
            let mut encoded = Vec::with_capacity(encoder.encoded_len());
            encoder.try_write(&mut encoded).expect("field emission");
            assert_eq!(Encoded::new(&encoded).decoded_len(), Ok(raw.len()));
            let ranges = [
                (32, 0),
                (17, 0),
                (17, 16),
                (17, 17),
                (17, 18),
                (17, 17 + encoded.len() / 2),
                (17, 18 + encoded.len()),
            ];
            for (source, dst) in ranges {
                let src_end = source + encoded.len();
                let dst_end = dst + raw.len();
                let mut owner = vec![0xa5; src_end.max(dst_end) + 17];
                owner[source..src_end].copy_from_slice(&encoded);
                assert!(Decoder::new(&mut owner).decode(source..src_end, dst) == Ok(raw.len()));
                assert_eq!(&owner[dst..dst + raw.len()], raw);
            }
        }
    }
}

#[test]
fn validates_octet_offsets() {
    for byte in 0..=u8::MAX {
        for index in 0..64 {
            let mut encoded = [b'A'; 68];
            encoded[index] = byte;
            let expected = if byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'/') {
                Ok(51)
            } else {
                Err(Error::Byte { index, byte })
            };
            assert!(Encoded::new(&encoded).validate() == expected);
        }
    }
}

#[test]
fn rejects_malformed_text() {
    assert_eq!(
        Encoded::new(b"A").validate(),
        Err(Error::Length { actual: 1 })
    );
    for (text, index) in [
        (b"A===".as_slice(), 1),
        (b"AB", 1),
        (b"dGhlIHNhbXBsZSBub25jZR==", 21),
    ] {
        let byte = text[index];
        assert_eq!(
            Encoded::new(text).validate(),
            Err(Error::Padding { index, byte })
        );
    }
    for (text, index) in [
        (b"AA=A".as_slice(), 2),
        (b"AA?A", 2),
        (b"dGhlIHNhbXBsZSBub25jZQ=A", 22),
    ] {
        let byte = text[index];
        assert_eq!(
            Encoded::new(text).validate(),
            Err(Error::Byte { index, byte })
        );
    }

    let mut lane = [b'A'; 32];
    lane[17] = b'?';
    let before = lane;
    assert_eq!(
        Decoder::new(&mut lane).decode(0..32, 0),
        Err(Error::Byte {
            index: 17,
            byte: b'?'
        })
    );
    assert_eq!(lane, before);
}

#[test]
fn reports_storage_bounds() {
    let mut owner = *b"AAAA";
    assert!(
        Decoder::new(&mut owner).decode(ops::Range { start: 3, end: 2 }, 0)
            == Err(Error::Source {
                start: 3,
                end: 2,
                capacity: 4,
            })
    );
    assert!(
        Decoder::new(&mut owner).decode(0..4, 2)
            == Err(Error::Output {
                start: 2,
                len: 3,
                capacity: 4,
            })
    );
    assert!(
        Decoder::new(&mut owner).decode(0..4, usize::MAX)
            == Err(Error::Output {
                start: usize::MAX,
                len: 3,
                capacity: 4,
            })
    );
}
