use std::num::NonZero;

use crate::common::http::{
    field::{
        Random,
        huffman::{self, Reference as _},
    },
    wire::integer,
};
use o3::buffer::{
    storage,
    write::{Commit, SpareExt as _, consume, raw::Slice},
};
use sark_core::http::field::metadata::{
    block::Value,
    hpack::huffman::{
        decoder::{self, DecodeError, Decoder},
        source::{Encoded, Literal, Source},
    },
    integer::{Error, Overflow, PrefixedInt, Width},
};

#[test]
fn rfc_authority() {
    let raw = huffman::AUTHORITY;
    let expected = huffman::AUTHORITY_ENCODED;
    let source = Source::new(raw)
        .try_measure()
        .expect("representable encoding");
    let mut encoded = Vec::with_capacity(source.encoded_len());
    source.try_encode(&mut encoded).expect("huffman output");
    assert_eq!(source.encoded_len(), expected.len());
    assert_eq!(encoded, expected);
    let encoded = Encoded::new(&encoded);
    assert_eq!(encoded.decode(Vec::new()).expect("decode"), raw);
    let mut out = Vec::with_capacity(huffman::PREFIX.len() + raw.len());
    out.extend_from_slice(huffman::PREFIX);
    let pointer = out.as_ptr();
    let out = encoded.decode(out).expect("valid encoded suffix");
    assert_eq!(out.as_ptr(), pointer);
    assert_eq!(&out[..huffman::PREFIX.len()], huffman::PREFIX);
    assert_eq!(&out[huffman::PREFIX.len()..], raw);
}

#[test]
fn split_state_round_trips() {
    let raw: Vec<u8> = (0..=u8::MAX).collect();
    let source = Source::new(&raw)
        .try_measure()
        .expect("representable encoding");
    let mut encoded = Vec::new();
    source.try_encode(&mut encoded).expect("huffman output");
    assert_eq!(source.encoded_len(), encoded.len());
    let mut staged = Vec::new();
    let block = Decoder::try_stage(&encoded, &mut staged).expect("stage");
    assert_eq!(block.commit(), raw.as_slice());

    for split in 0..=encoded.len() {
        let mut decoder = Decoder::new();
        let mut counter = Decoder::new();
        let mut decoded = Vec::new();
        let mut total = 0;
        for part in [&encoded[..split], &encoded[split..]] {
            let written;
            (decoder, decoded, written) = decoder
                .feed_into(part, decoded)
                .map_err(|failure| failure.cause)
                .expect("valid Huffman fragment")
                .into_parts();
            let count;
            (counter, count) = counter.feed_count(part).expect("valid Huffman fragment");
            assert_eq!(written, count);
            total += count;
        }
        decoder.finish().expect("valid final padding");
        counter.finish().expect("valid final padding");
        assert_eq!(total, raw.len());
        assert_eq!(decoded, raw, "split at encoded byte {split}");
    }
}

#[test]
fn rejects_eos_padding() {
    let mut staged = b"old".to_vec();
    for encoded in huffman::BAD_TAILS {
        assert!(
            Encoded::new(encoded).decode(Vec::new())
                == Err(DecodeError::InvalidEncoding(decoder::Error))
        );
        assert!(matches!(
            Decoder::try_stage(encoded, &mut staged),
            Err(DecodeError::InvalidEncoding(decoder::Error))
        ));
        assert_eq!(staged, b"old");
    }
}

#[test]
fn literal_tail() {
    let mut value = [b'a'; 8];
    for index in 0..value.len() {
        value[index] = b'b';
        let literal = Literal::<6>::try_new(&value).expect("six octets");
        let coded = literal.shorter().for_bytes(&value).expect("same field");
        assert_eq!(coded.try_decode().expect("valid padding"), value);
    }
}

#[test]
fn separates_sink_failure() {
    let encoded = Encoded::new(&[0x00, 0x45]);
    let Err(failure) = encoded.write_to(huffman::Reject) else {
        panic!("first symbol must fail");
    };
    assert_eq!(failure.cause, DecodeError::Sink(b'0'));
    assert_eq!(failure.progress.consumed(), 0);
    assert_eq!(failure.progress.decoded(), 0);

    for width in 1..=3 {
        let mut bytes = [0; 3];
        let sink = Slice::new(&mut bytes[..width]);
        match encoded.write_to(sink) {
            Ok((sink, decoded)) => {
                assert_eq!((width, decoded), (3, 3));
                assert_eq!(sink.into_mut(), b"012");
            }
            Err(failure) => {
                assert!(width < 3);
                assert_eq!(failure.cause, DecodeError::Sink(SHORT));
                assert_eq!(failure.progress.consumed(), 1);
                assert_eq!(failure.progress.decoded(), width);
                assert_eq!(failure.sink.into_mut(), &b"012"[..width]);
            }
        }
    }
}

#[test]
fn owner_paths_match() {
    let raw = huffman::RETAINED;
    let mut encoded = Vec::new();
    Source::new(raw)
        .try_encode(&mut encoded)
        .expect("huffman output");
    let encoded = Encoded::new(&encoded);

    assert_eq!(encoded.decoded_len(), Ok(raw.len()));
    let mut owner = storage::Owned::try_with(raw.len() + 16).expect("destination");
    let (writer, decoded) = encoded
        .write_to(owner.spare())
        .map_err(|failure| failure.cause)
        .expect("valid input must fit its output owner");
    assert_eq!(decoded, raw.len());
    Commit::commit(writer);
    assert_eq!(owner.as_ref(), raw);
}

const SHORT: consume::Error = consume::Error::empty(NonZero::<usize>::MIN);

#[test]
fn owner_rolls_back() {
    let mut encoded = Vec::new();
    Source::new(huffman::LONG)
        .try_encode(&mut encoded)
        .expect("huffman output");
    let invalid = DecodeError::InvalidEncoding(decoder::Error);
    for (wire, capacity, expected) in [
        (encoded.as_slice(), 3, DecodeError::Sink(SHORT)),
        (huffman::INVALID, 16, invalid),
    ] {
        let mut owner = storage::Owned::try_with(capacity).expect("destination");
        {
            let failure = Encoded::new(wire)
                .write_to(owner.spare())
                .err()
                .expect("decode failure");
            assert_eq!(failure.cause, expected);
            assert_eq!(failure.progress.decoded(), 3);
            assert!(failure.progress.consumed() < wire.len());
        }
        assert!(owner.as_ref().is_empty());
    }
}

#[test]
fn pair_grammar() {
    let mut wire = Vec::new();
    for a in [0, b' ', b'\t', b'0', b'a', 127, 255] {
        for b in 0..=255 {
            let raw = [a, b];
            wire.clear();
            Source::new(&raw).try_encode(&mut wire).expect("encode");
            let (decoder, value, len) = Decoder::check(&wire)
                .map_err(|failure| failure.cause)
                .expect("check")
                .into_parts();
            decoder.finish().expect("padding");
            let mut expected = Value::new();
            expected.extend(&raw);
            assert_eq!((len, value), (raw.len(), expected));
        }
    }
}

#[test]
fn dfa_matches_reference() {
    for byte in 0..=u8::MAX {
        check_wire(&[byte]);
    }

    let mut random = Random::new(0x9e37_79b9_7f4a_7c15);
    let mut input = [0u8; 8];
    for case in 0..8192usize {
        random.advance();
        let len = case % input.len() + 1;
        for byte in &mut input[..len] {
            *byte = random.advance() as u8;
        }
        check_wire(&input[..len]);
    }
}

fn check_wire(input: &[u8]) {
    assert_eq!(
        Encoded::new(input).decode(Vec::new()),
        input.try_decode().map_err(DecodeError::InvalidEncoding),
        "{input:02x?}"
    );
}

#[test]
fn roundtrips_boundaries() {
    check::<1>(0x80);
    check::<2>(0x80);
    check::<3>(0x80);
    check::<4>(0x80);
    check::<5>(0x80);
    check::<6>(0x80);
    check::<7>(0x80);
    check::<8>(0x00);
}

#[test]
fn separates_decode_errors() {
    let overflow = Overflow {
        value: (1 << 63) + 30,
        shift: 63,
        byte: 1,
    };
    reject(integer::TRUNCATED, Error::NeedMore);
    reject(integer::OVERFLOW, Error::Overflow(overflow));
    let mut bytes = [0x80; 11];
    bytes[0] = 0x1f;
    for terminal in 2..=0x7f {
        bytes[10] = terminal;
        let overflow = Overflow {
            value: 31,
            shift: 63,
            byte: terminal,
        };
        reject(&bytes, Error::Overflow(overflow));
    }
}

fn reject(bytes: &[u8], error: Error) {
    let mut input = bytes;
    assert_eq!(PrefixedInt::<5>::take(&mut input).err(), Some(error));
    assert_eq!(input, bytes);
}

#[test]
fn preserves_write_error() {
    let mut bytes = [0xa5; 3];
    let mut output = Slice::new(&mut bytes[..2]);
    assert_eq!(
        PrefixedInt::<5>::new(1337).try_encode(0, &mut output),
        Err(SHORT)
    );
    assert_eq!(output.len(), 2);
    assert_eq!(bytes, [31, 154, 0xa5]);
}

fn check<const BITS: u8>(prefix: u8)
where
    PrefixedInt<BITS>: Width,
{
    let mut encoded = Vec::new();
    for &value in integer::VALUES {
        let integer = PrefixedInt::<BITS>::new(value);
        encoded.clear();
        assert!(integer.try_encode(prefix, &mut encoded).is_ok());
        assert_eq!(integer.encoded_len().get(), encoded.len());
        assert_eq!(integer.pack::<11>(prefix).as_ref(), encoded);
        let mut bytes = [0; 11];
        let mut output = Slice::new(&mut bytes);
        integer.try_encode(prefix, &mut output).expect("wire bytes");
        let written = output.len();
        assert_eq!(&bytes[..written], encoded);
        for suffix in [b"".as_slice(), &[0xa5]] {
            encoded.extend_from_slice(suffix);
            let mut input = encoded.as_slice();
            assert!(PrefixedInt::<BITS>::take(&mut input) == Ok(integer));
            assert_eq!(input, suffix);
        }
    }
}
