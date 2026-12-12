use core::{convert::Infallible, ops};

use dope_quic::wire::stream::Id;
use o3::buffer::write::Sink as _;
use sark_core::manifold::stream::Boundary;
use sark_h3::{
    conn::{
        self, Connection,
        event::Event,
        io::Receive,
        options::{Config, Ingress, plan},
    },
    frame,
    qpack::decoder,
};
use sark_http::field::{
    head::Name,
    metadata::{
        block::{self, Connect},
        hpack::huffman::source::Source,
        integer::PrefixedInt,
        section::{
            self,
            rules::{self, Disposition},
            storage::{Fields, Tag},
        },
        strings::Encoding,
    },
};

use crate::common::conn::{Connection as _, next_event};

pub mod common;

fn string(bytes: &[u8], encoding: Encoding, out: &mut Vec<u8>) {
    match encoding {
        Encoding::Plain => {
            PrefixedInt::<7>::new(bytes.len() as u64)
                .try_encode(0, out)
                .expect("length");
            out.write_slice(bytes).expect("bytes");
        }
        Encoding::Huffman => {
            let measured = Source::new(bytes).try_measure().expect("huffman length");
            PrefixedInt::<7>::new(measured.encoded_len() as u64)
                .try_encode(0x80, out)
                .expect("length");
            measured.try_encode(out).expect("huffman bytes");
        }
    }
}

fn request(path: &[u8], extra: &[u8], encoding: Encoding) -> Vec<u8> {
    let mut block = vec![0, 0, 0xd1, 0xd6, 0x50, 1, b'x', 0x51];
    string(path, encoding, &mut block);
    block.push(0x26);
    block.extend_from_slice(b"x-name");
    string(extra, encoding, &mut block);
    let mut wire = Vec::new();
    frame::Payload::encode(frame::TYPE_HEADERS, &block, &mut wire).expect("frame");
    wire
}

fn is_open(path: &[u8], extra: &[u8], encoding: Encoding) -> bool {
    let wire = request(path, extra, encoding);
    let mut conn =
        Connection::<_, _, block::Plan>::try_validate(Connect::Disabled).expect("connection");
    Receive::new(&mut conn)
        .append(Id::ZERO, &wire, Boundary::More)
        .expect("request framing");
    matches!(
        next_event(&mut conn).expect("poll request"),
        Some(Event::Headers { .. })
    )
}

#[derive(Default)]
struct Stable {
    path: Option<ops::Range<usize>>,
    name: Option<ops::Range<usize>>,
}

impl section::Policy for Stable {
    type Selection = (Option<ops::Range<usize>>, Option<ops::Range<usize>>);
    type Block = Fields;

    fn finish(self) -> Self::Selection {
        (self.path, self.name)
    }
}

impl rules::Plan for Stable {
    type Inspect = Infallible;
    const SKIP_DISCARDED: bool = true;

    fn disposition(input: rules::Candidate<'_, Self>) -> Disposition<Self::Inspect> {
        let (name, known) = input.identify();
        match known {
            Name::Path => Disposition::Tagged(Tag::PATH),
            Name::Regular if name.is_equal(b"x-name") => Disposition::Tagged(Tag::USER),
            _ => Disposition::Discard,
        }
    }

    fn inspect(token: Self::Inspect, _: rules::Observation<'_, Self>) -> block::Validation {
        match token {}
    }

    fn commit(input: rules::Commit<'_, Self>) -> block::Validation {
        let (this, mode, range) = input.store();
        match mode {
            Tag::PATH => this.path = Some(range),
            Tag::USER => this.name = Some(range),
            _ => {}
        }
        block::Validation::Valid
    }
}

#[derive(Default)]
struct Declared {
    stored: Vec<ops::Range<usize>>,
}

impl section::Policy for Declared {
    type Selection = Vec<ops::Range<usize>>;
    type Block = Fields;

    fn finish(self) -> Self::Selection {
        self.stored
    }
}

impl rules::Plan for Declared {
    type Inspect = Infallible;
    const SKIP_DISCARDED: bool = false;

    fn disposition(input: rules::Candidate<'_, Self>) -> Disposition<Self::Inspect> {
        let name = input.name();
        if name.starts_with(b":") || name.is_equal(b"x-name") {
            Disposition::Tagged(Tag::USER)
        } else {
            Disposition::Discard
        }
    }

    fn inspect(token: Self::Inspect, _: rules::Observation<'_, Self>) -> block::Validation {
        match token {}
    }

    fn commit(input: rules::Commit<'_, Self>) -> block::Validation {
        let (this, _, range) = input.store();
        this.stored.push(range);
        block::Validation::Valid
    }
}

fn stored<P: rules::Policy<Block = Fields>>(
    path: &[u8],
    extra: &[u8],
    encoding: Encoding,
) -> Option<(Vec<Vec<u8>>, P::Selection)> {
    let wire = request(path, extra, encoding);
    let mut conn: Connection<'_, P, rules::RejectPush, block::Plan> =
        plan::Config::new(Config::default())
            .expect("configuration")
            .build()
            .expect("connection");
    Receive::new(&mut conn)
        .append(Id::ZERO, &wire, Boundary::More)
        .expect("request framing");
    match next_event(&mut conn).expect("poll request") {
        Some(Event::Headers { head, .. }) => {
            let (fields, pick, _) = head.into_parts();
            let values = fields
                .iter_from(0)
                .expect("retained fields")
                .map(|field| field.expect("retained field").2.to_vec())
                .collect();
            Some((values, pick))
        }
        _ => None,
    }
}

fn is_text(value: &[u8]) -> bool {
    let mut scan = block::Value::new();
    for &byte in value {
        scan.push(byte);
    }
    scan.is_valid()
}

fn is_target(value: &[u8]) -> bool {
    matches!(value, [b'/', rest @ ..] if rest.iter().all(|byte| {
        byte.is_ascii_alphanumeric() || b"-._~!$&'()*+,;=:@/?".contains(byte)
    }))
}

#[test]
fn path_bytes_match_grammar() {
    for encoding in [Encoding::Plain, Encoding::Huffman] {
        for byte in 0..=u8::MAX {
            for path in [[byte, b'a', b'a'], [b'/', byte, b'a'], [b'/', b'a', byte]] {
                let expect = is_target(&path);
                assert!(is_text(&path) || !expect);
                assert_eq!(is_open(&path, b"a", encoding), expect, "{path:?}");
            }
        }
    }
}

fn named(name: &[u8], encoding: Encoding) -> Vec<u8> {
    let mut block = vec![0, 0, 0xd1, 0xd6, 0x50, 1, b'x', 0x51, 2, b'/', b'a'];
    match encoding {
        Encoding::Plain => {
            PrefixedInt::<3>::new(name.len() as u64)
                .try_encode(0x20, &mut block)
                .expect("length");
            block.write_slice(name).expect("bytes");
        }
        Encoding::Huffman => {
            let measured = Source::new(name).try_measure().expect("huffman length");
            PrefixedInt::<3>::new(measured.encoded_len() as u64)
                .try_encode(0x28, &mut block)
                .expect("length");
            measured.try_encode(&mut block).expect("huffman bytes");
        }
    }
    string(b"a", encoding, &mut block);
    let mut wire = Vec::new();
    frame::Payload::encode(frame::TYPE_HEADERS, &block, &mut wire).expect("frame");
    wire
}

fn is_named<P: rules::Policy>(name: &[u8], encoding: Encoding) -> bool {
    let wire = named(name, encoding);
    let mut conn: Connection<'_, P, rules::RejectPush, block::Plan> =
        plan::Config::new(Config::default())
            .expect("configuration")
            .build()
            .expect("connection");
    Receive::new(&mut conn)
        .append(Id::ZERO, &wire, Boundary::More)
        .expect("request framing");
    matches!(
        next_event(&mut conn).expect("poll request"),
        Some(Event::Headers { .. })
    )
}

#[test]
fn name_bytes_match_token() {
    for byte in 0..=u8::MAX {
        for name in [[byte, b'a', b'a'], [b'a', byte, b'a'], [b'a', b'a', byte]] {
            let expect = name.iter().all(|byte| {
                byte.is_ascii_lowercase()
                    || byte.is_ascii_digit()
                    || b"!#$%&'*+-.^_`|~".contains(byte)
            });
            for encoding in [Encoding::Plain, Encoding::Huffman] {
                assert_eq!(
                    is_named::<rules::RetainRaw>(&name, encoding),
                    expect,
                    "{name:?}"
                );
                assert_eq!(is_named::<Stable>(&name, encoding), expect, "{name:?}");
                assert_eq!(is_named::<Declared>(&name, encoding), expect, "{name:?}");
            }
        }
    }
}

#[test]
fn tagged_path_grammar() {
    for encoding in [Encoding::Plain, Encoding::Huffman] {
        for byte in 0..=u8::MAX {
            for path in [[byte, b'a', b'a'], [b'/', byte, b'a'], [b'/', b'a', byte]] {
                let expect = is_target(&path);
                let stable = stored::<Stable>(&path, b"a", encoding);
                assert_eq!(stable.is_some(), expect, "{path:?}");
                if let Some((values, (target, name))) = stable {
                    assert_eq!(values, [&path[..], b"a"], "{path:?}");
                    assert_eq!(target.map(|range| range.len()), Some(3));
                    assert_eq!(name.map(|range| range.len()), Some(1));
                }
                let declared = stored::<Declared>(&path, b"a", encoding);
                assert_eq!(declared.is_some(), expect, "{path:?}");
                if let Some((values, ranges)) = declared {
                    assert_eq!(values, [&b"GET"[..], b"http", b"x", &path, b"a"]);
                    assert_eq!(ranges.len(), 5);
                }
            }
        }
    }
}

#[test]
fn tagged_value_text() {
    for encoding in [Encoding::Plain, Encoding::Huffman] {
        for byte in 0..=u8::MAX {
            for value in [[byte, b'a', b'a'], [b'a', byte, b'a'], [b'a', b'a', byte]] {
                let expect = is_text(&value);
                let stable = stored::<Stable>(b"/a", &value, encoding);
                assert_eq!(stable.is_some(), expect, "{value:?}");
                if let Some((values, _)) = stable {
                    assert_eq!(values, [b"/a", &value[..]], "{value:?}");
                }
                let declared = stored::<Declared>(b"/a", &value, encoding);
                assert_eq!(declared.is_some(), expect, "{value:?}");
                if let Some((values, _)) = declared {
                    assert_eq!(values, [&b"GET"[..], b"http", b"x", b"/a", &value]);
                }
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
        let wire = request(&path, b"a", Encoding::Huffman);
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
fn value_bytes_match_text() {
    for encoding in [Encoding::Plain, Encoding::Huffman] {
        for byte in 0..=u8::MAX {
            for value in [[byte, b'a', b'a'], [b'a', byte, b'a'], [b'a', b'a', byte]] {
                assert_eq!(
                    is_open(b"/a", &value, encoding),
                    is_text(&value),
                    "{value:?}"
                );
            }
        }
    }
}
