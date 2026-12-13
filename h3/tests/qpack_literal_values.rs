pub mod common;

use common::{
    conn::next_event,
    qpack::wire::{Declared, Stable, Wire},
};
use dope_quic::wire::stream::Id;
use sark_core::manifold::stream::Boundary;
use sark_h3::{
    conn::{
        self, Connection,
        io::Receive,
        options::{Config, Ingress, plan},
    },
    frame,
    qpack::decoder,
};
use sark_http::field::metadata::{block, section::rules, strings::Encoding};

#[test]
fn literal_grammar() {
    let plan = plan::Config::new(Config::default()).expect("plan");
    for encoding in [Encoding::Plain, Encoding::Huffman] {
        for byte in 0..=u8::MAX {
            for index in 0..3 {
                for target in [true, false] {
                    let mut bytes = if target { *b"/aa" } else { *b"aaa" };
                    bytes[index] = byte;
                    let mut text = block::Value::new();
                    for b in bytes {
                        text.push(b);
                    }
                    let (path, value, expected) = if target {
                        let valid = bytes[0] == b'/'
                            && bytes[1..].iter().all(|b| {
                                b.is_ascii_alphanumeric() || b"-._~!$&'()*+,;=:@/?".contains(b)
                            });
                        assert!(text.is_valid() || !valid);
                        (bytes.as_slice(), b"a".as_slice(), valid)
                    } else {
                        (b"/a".as_slice(), bytes.as_slice(), text.is_valid())
                    };
                    let wire = Wire::try_request(
                        (path, encoding),
                        (b"x-name", Encoding::Plain),
                        (value, encoding),
                    )
                    .expect("request");
                    let raw = wire
                        .try_head::<rules::RetainRaw>(&plan)
                        .expect("raw")
                        .is_some();
                    assert_eq!(raw, expected, "{bytes:?}");
                    let stable = wire.try_head::<Stable>(&plan).expect("stable");
                    let declared = wire.try_head::<Declared>(&plan).expect("declared");
                    assert_eq!(stable.is_some(), expected, "{bytes:?}");
                    assert_eq!(declared.is_some(), expected, "{bytes:?}");
                    if let (Some(stable), Some(declared)) = (stable, declared) {
                        let (tags, (uri, name), _) = stable.into_parts();
                        assert_eq!(uri.map(|range| range.len()), Some(path.len()));
                        assert_eq!(name.map(|range| range.len()), Some(value.len()));
                        let (all, count, _) = declared.into_parts();
                        let fields = [b"GET".as_slice(), b"http", b"x", path, value];
                        assert_eq!(count, fields.len());
                        for (stored, want) in [(&tags, &fields[3..]), (&all, &fields[..])] {
                            let iter = stored.iter_from(0).expect("stored fields");
                            assert!(
                                iter.map(|field| field.expect("field").2)
                                    .eq(want.iter().copied()),
                                "{bytes:?}"
                            );
                        }
                    }
                }
            }
        }
    }
}

#[test]
fn name_bytes_match_token() {
    let plan = plan::Config::new(Config::default()).expect("plan");
    for byte in 0..=u8::MAX {
        let expect = byte.is_ascii_lowercase()
            || byte.is_ascii_digit()
            || b"!#$%&'*+-.^_`|~".contains(&byte);
        for name in [[byte, b'a', b'a'], [b'a', byte, b'a'], [b'a', b'a', byte]] {
            for encoding in [Encoding::Plain, Encoding::Huffman] {
                let wire = Wire::try_request(
                    (b"/a", Encoding::Plain),
                    (&name, encoding),
                    (b"a", encoding),
                )
                .expect("name");
                assert_eq!(
                    wire.try_head::<rules::RetainRaw>(&plan)
                        .expect("raw")
                        .is_some(),
                    expect,
                    "{name:?}"
                );
                assert_eq!(
                    wire.try_head::<Stable>(&plan).expect("stable").is_some(),
                    expect,
                    "{name:?}"
                );
                assert_eq!(
                    wire.try_head::<Declared>(&plan)
                        .expect("declared")
                        .is_some(),
                    expect,
                    "{name:?}"
                );
            }
        }
    }
}

#[test]
fn tagged_keeps_budget() {
    for (len, error) in [
        (
            40,
            decoder::Error::LiteralCapacity {
                written: 35,
                additional: 1,
                maximum: 35,
            },
        ),
        (
            30,
            decoder::Error::FieldCapacity {
                available: 5,
                required: 32,
            },
        ),
        (
            17,
            decoder::Error::FieldCapacity {
                available: 18,
                required: 32,
            },
        ),
    ] {
        let mut path = vec![b'a'; len];
        path[0] = b'/';
        let Wire(wire) = Wire::try_request(
            (&path, Encoding::Huffman),
            (b"x-name", Encoding::Plain),
            (b"a", Encoding::Huffman),
        )
        .expect("request");
        let mut conn: Connection<'_, Stable, rules::RejectPush, block::Plan> =
            plan::Config::new(Config {
                ingress: Ingress {
                    field_section_bytes: 200,
                    ..Ingress::default()
                },
                ..Config::default()
            })
            .expect("configuration")
            .build()
            .expect("connection");
        let failure = Receive::new(&mut conn)
            .append(Id::ZERO, &wire, Boundary::More)
            .and_then(|()| next_event(&mut conn))
            .err();
        assert_eq!(failure, Some(conn::Error::Qpack(error)), "{len}");
    }
}

#[test]
fn stage_order() {
    let mut wire = Vec::new();
    frame::Payload::encode(frame::TYPE_HEADERS, &[0, 0, 0x51, 0x82, 0, 0], &mut wire)
        .expect("headers");
    for (limit, error) in [
        (
            39,
            decoder::Error::LiteralCapacity {
                written: 2,
                additional: 1,
                maximum: 2,
            },
        ),
        (40, decoder::Error::LiteralEncoding),
        (41, decoder::Error::LiteralEncoding),
    ] {
        let mut conn = Connection::<_, _, block::Plan>::with_config(Config {
            ingress: Ingress {
                field_section_bytes: limit,
                ..Ingress::default()
            },
            ..Config::default()
        })
        .expect("connection");
        let failure = Receive::new(&mut conn)
            .append(Id::ZERO, &wire, Boundary::More)
            .and_then(|()| next_event(&mut conn))
            .err();
        assert_eq!(failure, Some(conn::Error::Qpack(error)), "{limit}");
    }
}

#[test]
fn skip_padding() {
    let Wire(mut wire) = Wire::try_request(
        (b"/a", Encoding::Plain),
        (b"x-long-field-name", Encoding::Huffman),
        (b"a", Encoding::Huffman),
    )
    .expect("request");
    *wire.last_mut().expect("Huffman value") = 0xff;
    let mut conn: Connection<'_, rules::Discard, rules::RejectPush, block::Plan> =
        plan::Config::new(Config::default())
            .expect("configuration")
            .build()
            .expect("connection");
    let failure = Receive::new(&mut conn)
        .append(Id::ZERO, wire, Boundary::More)
        .and_then(|()| next_event(&mut conn))
        .err();
    assert_eq!(
        failure,
        Some(conn::Error::Qpack(decoder::Error::LiteralEncoding))
    );
}
