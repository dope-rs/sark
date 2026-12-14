use dope_quic::wire::stream::Id;
use dope_test::alloc::{Activity, Tracker};
use sark_core::manifold::stream::Boundary;
use sark_core::{
    http::{
        field::metadata::block,
        payload::compress::dynamic::{ENTRY_OVERHEAD, table::delta::buffer::Storage},
    },
    literal,
};
use sark_h3::{
    conn::{self, Connection, io::Send, output::Content},
    frame::ErrorCode,
    qpack::{
        decoder,
        encoder::{Encoder, Error},
    },
};

use crate::common::{
    conn::next_event,
    field::{REQUEST, entry},
};
use sark_core::http::field::metadata::strings::Encoding;

#[test]
fn cold_delta_allocates() {
    let mut encoder = Encoder::try_table(2048).expect("table");
    let mut wire = Vec::with_capacity(128);
    let trace = Tracker::begin();
    let storage = Storage::try_new(2048, 2048 / ENTRY_OVERHEAD).expect("journal");
    let resident = trace.finish().allocated_bytes;
    drop(storage);
    let field = literal!(entry(b"x-cold", b"value"));
    for expected in [(2, resident + 13), (0, 0)] {
        let trace = Tracker::begin();
        encoder.encode(0, [field], &mut wire).expect("insert");
        let used = trace.finish();
        assert_eq!((used.allocations, used.allocated_bytes), expected);
        if expected.0 != 0 {
            assert!(!encoder.take_wire().is_empty());
            wire.clear();
        }
    }
}

#[test]
fn inline_wire_moves() {
    let mut encoder = Encoder::try_table(256).expect("encoder");
    let trace = Tracker::begin();
    let capacity = encoder.take_wire();
    assert_eq!(trace.finish(), Activity::default());
    assert_eq!(&capacity[..], [0x3f, 0xe1, 0x01]);

    let mut wire = Vec::with_capacity(64);
    encoder
        .encode(0, [literal!(entry(b"x-inline", b"value"))], &mut wire)
        .expect("insert");
    let trace = Tracker::begin();
    let delta = encoder.take_wire();
    assert_eq!(trace.finish(), Activity::default());
    assert!(!delta.is_empty());
}

#[test]
fn bounds_references() {
    use sark_h3::qpack::dynamics;

    let mut decoder = decoder::Decoder::try_dynamic(256, 256).expect("QPACK table");
    decoder
        .ingest(b"\x3f\xe1\x01\x43x-a\x01v\x43x-b\x01w")
        .expect("two dynamic entries");
    for encoded in [[2, 1, 0x80], [2, 0x80, 0x11]] {
        assert!(matches!(
            decoder.decode(&encoded),
            Err(decoder::Error::DynamicReference(
                dynamics::Reference::Required { absolute: 1, .. }
            ))
        ));
    }
    for encoded in [[2, 1, 0x81], [2, 0x80, 0x10]] {
        let fields = decoder
            .decode(&encoded)
            .expect("reference within declared count");
        assert!(
            fields
                .iter()
                .eq([literal!(entry(b"x-a", b"v")).as_record()])
        );
    }
}

#[test]
fn rejects_split_overflow() {
    use decoder::ingress::error::{Error, Overflow};

    for (prefix, value) in [(&[0x3f][..], 31), (&[0x3f, 0xe1, 0x01, 0xc0, 0x7f], 127)] {
        let mut encoded = [0x80; 15];
        let last = prefix.len() + 9;
        encoded[..prefix.len()].copy_from_slice(prefix);
        encoded[last] = 0x02;
        let encoded = &encoded[..=last];
        for split in 0..=encoded.len() {
            let mut decoder = decoder::Decoder::try_dynamic(256, 256).expect("QPACK table");
            let result = decoder
                .ingest(&encoded[..split])
                .and_then(|_| decoder.ingest(&encoded[split..]));
            let position = if split == encoded.len() {
                last
            } else {
                last - split
            };
            assert_eq!(
                result,
                Err(Error::Integer(Overflow {
                    position,
                    value,
                    shift: 63,
                    byte: 0x02,
                })),
                "prefix {prefix:?} split at {split}",
            );
        }
    }
}

#[test]
fn failure_is_atomic() {
    let key = [b'w'; 96];
    let value = [b'v'; 96];
    let name = [b'n'; 80];
    let data = [b'x'; 80];
    for (capacity, size, room, field) in [
        (512, 64, 6, literal!(entry(b"x-atomic", b"uncommitted"))),
        (1024, 96, 256, entry(&name, &data).expect("large field")),
    ] {
        let mut encoder = Encoder::try_table(capacity).expect("table");
        let mut warm = Vec::with_capacity(256);
        let seed = entry(&key[..size], &value[..size]).expect("seed");
        encoder.encode(0, [seed], &mut warm).expect("insert");
        assert!(!encoder.take_wire().is_empty());
        let mut output = Vec::with_capacity(room);
        output.extend_from_slice(b"prefix");
        let refusal = Tracker::refuse(0);
        let result = encoder.encode(0, [field], &mut output);
        assert!(refusal.is_taken());
        drop(refusal);
        assert_eq!(result, Err(Error::Allocation(o3::alloc::Error::Exhausted)));
        assert_eq!(output, b"prefix");
        assert!(encoder.take_wire().is_empty());
        encoder.encode(0, [field], &mut output).expect("retry");
        assert!(output.len() > b"prefix".len());
        assert!(!encoder.take_wire().is_empty());
    }
}

#[test]
fn large_delta_adds_owner() {
    const VALUE_LEN: usize = 16 * 1024;
    let mut encoder = Encoder::try_table(96 * 1024).expect("table");
    let mut wire = Vec::with_capacity(VALUE_LEN + 64);
    let first = [b'a'; VALUE_LEN];
    let second = [b'b'; VALUE_LEN];
    let alpha = entry(b"x-large-alpha", &first).expect("seed");
    let bravo = entry(b"x-large-bravo", &second).expect("next");
    encoder.encode(0, [alpha], &mut wire).expect("seed");
    assert!(!encoder.take_wire().is_empty());
    wire.clear();
    let trace = Tracker::begin();
    encoder.encode(0, [bravo], &mut wire).expect("insert");
    assert_eq!(trace.finish().allocations, 1);
}

#[test]
fn field_paths_are_packed() {
    let large = vec![b'x'; 64 * 1024];
    let mut sender = Connection::<_, _, block::Plan>::new().expect("sender");
    let status = literal!(entry(b":status", b"200"));
    Send::new(&mut sender)
        .headers(Id::ZERO, [status], Boundary::More)
        .expect("prime");
    drop(sender.events().poll_write().expect("primed output"));
    for (id, field) in [
        (Id::ZERO, entry(b"content-type", &large).expect("field")),
        (Id::new(4).expect("stream"), status),
    ] {
        let trace = Tracker::begin();
        Send::new(&mut sender)
            .headers(id, [field], Boundary::More)
            .expect("headers");
        assert_eq!(trace.finish().allocations, 1);
        let write = sender
            .events()
            .poll_write()
            .expect("output")
            .expect("write");
        if id == Id::ZERO {
            assert!(matches!(
                write.content,
                Content::Wire {
                    payload: Some(_),
                    ..
                }
            ));
        }
    }

    let fields = [REQUEST[0], literal!(entry(b"x-direct", b"segmented"))];
    let section = Encoder::new().encode_for(0, fields).expect("section");
    let ptr = section.lines().as_ptr();
    let mut flat = Vec::with_capacity(section.encoded_len());
    Encoder::new().encode(0, fields, &mut flat).expect("flat");
    let mut prefix = Vec::with_capacity(section.prefix_len());
    section.try_prefix(&mut prefix).expect("prefix");
    let lines = section.into_lines();
    assert_eq!(ptr, lines.as_ptr());
    assert!(prefix.iter().chain(&lines).eq(&flat));

    let key = [b'n'; 64];
    let value = [b'v'; 256];
    let seed = entry(&key, &value).expect("seed");
    for (dynamic, mut encoder) in [
        (false, Encoder::new()),
        (true, Encoder::try_table(2048).expect("table")),
    ] {
        let mut wire = Vec::with_capacity(512);
        encoder.encode(0, [seed], &mut wire).expect("prime");
        if dynamic {
            assert!(!encoder.take_wire().is_empty());
        }
        wire.clear();
        let trace = Tracker::begin();
        encoder
            .encode(0, [literal!(entry(b"x", b"y"))], &mut wire)
            .expect("reuse");
        assert_eq!(trace.finish().allocations, 0);
    }
}

#[test]
fn decode_uses_pool() {
    let literals = [REQUEST[0], literal!(entry(b"x-direct", b"huffman value"))];
    let mut encoder = Encoder::new();
    encoder.set_encoding(Encoding::Huffman);
    let mut literal = Vec::new();
    encoder.encode(0, literals, &mut literal).expect("literal");
    let mut decoder = decoder::Decoder::try_dynamic(4096, 0).expect("pool");
    let trace = Tracker::begin();
    let decoded = decoder.decode(&literal).expect("literal");
    assert_eq!(trace.finish().allocations, 0);
    assert!(decoded.iter().eq(literals.map(|field| field.as_record())));

    let field = literal!(entry(b"x-dynamic", b"retained once"));
    let mut encoder = Encoder::try_table(256).expect("table");
    encoder.set_blocked(1);
    let mut wire = Vec::new();
    encoder.encode(0, [field], &mut wire).expect("seed");
    let updates = encoder.take_wire();
    wire.clear();
    encoder.encode(0, [field], &mut wire).expect("reference");
    for received in [false, true] {
        let mut decoder = decoder::Decoder::try_dynamic(4096, 256).expect("pool");
        if received {
            decoder.ingest(&updates).expect("updates");
        }
        let trace = Tracker::begin();
        let decoded = decoder.decode(&wire);
        assert_eq!(trace.finish().allocations, 0);
        if received {
            assert!(decoded.expect("reference").iter().eq([field.as_record()]));
        } else {
            assert!(matches!(decoded, Err(decoder::Error::Blocked { .. })));
        }
    }

    let oversize = vec![b'a'; 4096];
    for (limit, encoding, field, error) in [
        (
            41,
            Encoding::Plain,
            REQUEST[0],
            decoder::Error::FieldCapacity {
                available: 2,
                required: 3,
            },
        ),
        (
            64,
            Encoding::Huffman,
            entry(b"x-oversized", &oversize).expect("field"),
            decoder::Error::LiteralCapacity {
                written: 21,
                additional: 1,
                maximum: 21,
            },
        ),
    ] {
        let mut encoder = Encoder::new();
        encoder.set_encoding(encoding);
        wire.clear();
        encoder.encode(0, [field], &mut wire).expect("encode");
        let mut decoder = decoder::Decoder::try_dynamic(limit, 0).expect("pool");
        let trace = Tracker::begin();
        let failure = decoder.decode(&wire).err();
        if matches!(encoding, Encoding::Huffman) {
            assert_eq!(trace.finish().allocations, 0);
        }
        assert_eq!(failure.as_ref(), Some(&error));
        assert_eq!(
            conn::Error::Qpack(error).code::<false>(),
            ErrorCode::ExcessiveLoad
        );
    }
}

#[test]
fn retains_literal_heads() {
    use sark_h3::{
        conn::{event::Event, io::Receive},
        frame,
    };

    for encoding in [Encoding::Plain, Encoding::Huffman] {
        let values = [
            (b"alpha".as_slice(), b"bravo".as_slice()),
            (b"charlie".as_slice(), b"delta".as_slice()),
        ];
        let mut conn = Connection::<_, _, block::Plan>::new().expect("request connection");
        let mut encoder = Encoder::new();
        encoder.set_encoding(encoding);
        let retained = [0, 1].map(|index| {
            let (first, second) = values[index];
            let fields = [
                REQUEST[0],
                REQUEST[1],
                REQUEST[2],
                literal!(entry(b":path", b"/literal")),
                entry(b"x-first", first).expect("field fixture"),
                entry(b"x-second", second).expect("field fixture"),
            ];
            let stream = Id::new(index as u64 * 4).expect("request stream");
            let mut block = Vec::new();
            encoder
                .encode(stream.get(), fields, &mut block)
                .expect("literal block");
            let mut wire = Vec::new();
            frame::Payload::encode(frame::TYPE_HEADERS, &block, &mut wire).expect("headers frame");
            let parts = match encoding {
                Encoding::Plain => {
                    let name = wire
                        .windows(7)
                        .position(|bytes| bytes == b"x-first")
                        .expect("literal name")
                        + 3;
                    let value = wire
                        .windows(first.len())
                        .position(|bytes| bytes == first)
                        .expect("literal value")
                        + 2;
                    [&wire[..name], &wire[name..value], &wire[value..]]
                }
                Encoding::Huffman => [&[][..], &[][..], &wire],
            };
            let trace = Tracker::begin();
            for (part, bytes) in parts.into_iter().enumerate() {
                if !bytes.is_empty() {
                    let end = if part == 2 {
                        Boundary::End
                    } else {
                        Boundary::More
                    };
                    Receive::new(&mut conn)
                        .append(stream, bytes, end)
                        .expect("request ingress");
                }
            }
            let Some(Event::Headers { head, .. }) = next_event(&mut conn).expect("request") else {
                panic!("headers")
            };
            let fields = head.into_parts().0;
            assert_eq!(
                trace.finish().allocations,
                match encoding {
                    Encoding::Plain => [3, 4][index],
                    Encoding::Huffman => [4, 2][index],
                },
                "split plain literals allocate only ingress segments and retained fields"
            );
            fields
        });
        for (fields, (first, second)) in retained.iter().zip(values) {
            assert_eq!(fields.get(b":authority"), Some(b"example.test".as_slice()));
            assert_eq!(fields.get(b":path"), Some(b"/literal".as_slice()));
            assert_eq!(fields.get(b"x-first"), Some(first));
            assert_eq!(fields.get(b"x-second"), Some(second));
        }
    }
}

#[test]
fn split_literal_capacity() {
    use sark_h3::{
        conn::{
            io::Receive,
            options::{Config, Ingress},
        },
        frame,
    };

    let mut block = Vec::new();
    Encoder::new()
        .encode(0, [literal!(entry(b"x-split", b"0123456789"))], &mut block)
        .expect("literal block");
    let mut wire = Vec::new();
    frame::Payload::encode(frame::TYPE_HEADERS, &block, &mut wire).expect("headers frame");
    let name = wire
        .windows(7)
        .position(|bytes| bytes == b"x-split")
        .expect("literal name")
        + 3;
    let value = wire
        .windows(10)
        .position(|bytes| bytes == b"0123456789")
        .expect("literal value")
        + 5;
    for (limit, written, extra, maximum) in [(38, 3, 4, 6), (48, 5, 5, 9)] {
        let mut conn = Connection::<_, _, block::Plan>::with_config(Config {
            ingress: Ingress {
                field_section_bytes: limit,
                ..Ingress::default()
            },
            ..Config::default()
        })
        .expect("bounded connection");
        for bytes in [&wire[..name], &wire[name..value]] {
            Receive::new(&mut conn)
                .append(Id::ZERO, bytes, Boundary::More)
                .expect("partial header");
        }
        let error = Receive::new(&mut conn)
            .append(Id::ZERO, &wire[value..], Boundary::End)
            .and_then(|()| next_event(&mut conn))
            .err();
        assert_eq!(
            error,
            Some(conn::Error::Qpack(decoder::Error::LiteralCapacity {
                written,
                additional: extra,
                maximum
            })),
            "split literal exceeds field budget"
        );
    }
}
