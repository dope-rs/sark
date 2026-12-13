use crate::common::stream::Stream as _;
use core::num::NonZero;
use sark_http::field::metadata::block;

use sark_http::literal;

use crate::common::{
    conn::{build::Settings as _, next_event, payload::Write as _},
    field::entry,
    message::promise::Authority,
    qpack,
    qpack::{Generated, wire::Wire},
};
pub mod common;

use dope_quic::wire::{stream::Id, varint};
use dope_test::alloc::Tracker;
use sark_core::manifold::stream::Boundary;
use sark_h3::{
    conn::{
        Connection, Error,
        event::Event,
        io::{Receive, Send},
        options,
        options::plan,
    },
    frame::{self, ErrorCode, ParseError, Payload, Settings},
    qpack::{
        decoder::Decoder,
        encoder::{self, Encoder},
        stream::{self, Instruction},
    },
};
use sark_http::field::{
    Entry, Indexing, Lower, Value,
    metadata::{block::Connect, section::rules, strings::Encoding},
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn generated_failure() {
    let value = vec![b'v'; 8192];
    let source = Generated(
        literal!(Lower::try_bytes(b"x-generated")),
        Value::new(value.as_slice()).expect("valid value"),
        Indexing::Never,
    );
    let mut encoder = Encoder::new();
    let mut output = b"prefix".to_vec();
    let failed = Tracker::fail_after(1, || encoder.encode(0, &source, &mut output));
    assert_eq!(
        failed,
        Err(encoder::Error::Allocation(o3::alloc::Error::Exhausted))
    );
    assert_eq!(output, b"prefix");

    encoder.encode(0, &source, &mut output).expect("retry");
    let mut decoder = Decoder::try_new(value.len() + 64).expect("decoder");
    let fields = decoder.decode(&output[6..]).expect("generated field");
    assert!(
        fields.iter().eq([entry(b"x-generated", &value)
            .expect("field")
            .with_index(Indexing::Never)
            .as_record()])
    );
}

#[test]
fn split_static_group() {
    let name = literal!(Lower::try_bytes(b"access-control-allow-headers"));
    let value = literal!(Value::try_bytes(b"*"));
    let mut encoder = Encoder::new();
    let field = Generated(name, value, Indexing::Allowed);
    let named = encoder.encode_for(0, field).expect("generated field");
    assert_eq!(named.lines(), [0x5f, 18, 1, b'*']);
    let field = Entry::new(name, value);
    let exact = encoder.encode_for(4, [field]).expect("indexed field");
    assert_eq!(exact.lines(), [0xff, 12]);
    let last = literal!(entry(b"x-xss-protection", b"1; mode=block"));
    let first = literal!(entry(b":status", b"100"));
    let short = encoder.encode_for(8, [last]).expect("short static index");
    let long = encoder.encode_for(12, [first]).expect("saturated prefix");
    assert_eq!(short.lines(), [0xfe]);
    assert_eq!(long.lines(), [0xff, 0]);
}

#[test]
fn static_growth_retry() {
    let mut encoder = Encoder::new();
    let field = literal!(entry(b":status", b"200"));
    let mut output = Vec::with_capacity(6);
    output.extend_from_slice(b"prefix");
    assert_eq!(
        Tracker::fail_after(0, || encoder.encode(0, [field], &mut output)),
        Err(encoder::Error::Allocation(o3::alloc::Error::Exhausted))
    );
    assert_eq!(output, b"prefix");
    encoder.encode(0, [field], &mut output).expect("retry");
    assert_eq!(output, b"prefix\x00\x00\xd9");
}

#[test]
fn peer_count_wrap() {
    let mut sender = Connection::<_, _, block::Plan>::with_config(options::Config {
        qpack: options::Qpack {
            encoder: options::Encode {
                table_bytes: 256,
                ..Default::default()
            },
            ..Default::default()
        },
        ..Default::default()
    })
    .expect("sender");
    Send::new(&mut sender)
        .headers(
            Id::ZERO,
            [literal!(entry(b":status", b"200"))],
            Boundary::More,
        )
        .expect("initial static section");
    assert!(
        sender
            .events()
            .poll_write()
            .expect("initial write")
            .is_some()
    );
    let settings = Settings::new(
        varint::VarInt::from_u16(4096),
        None,
        varint::VarInt::from_u8(1),
        Connect::Disabled,
    );
    Receive::new(&mut sender)
        .append(
            Id::new(2).expect("control id"),
            settings.try_wire().expect("settings"),
            Boundary::More,
        )
        .expect("settings input");
    assert!(matches!(
        next_event(&mut sender).expect("settings event"),
        Some(Event::Settings(_))
    ));
    let id = Id::new(3).expect("encoder id");
    sender.control().open_encoder(id).expect("encoder stream");
    sender
        .events()
        .poll_write()
        .expect("stream prefix")
        .expect("stream prefix");
    sender.control().set_capacity(256).expect("active capacity");
    let mut decoder = Decoder::try_dynamic(256, 4096).expect("decoder");
    let capacity = sender
        .events()
        .poll_write()
        .expect("capacity")
        .expect("capacity")
        .try_bytes()
        .expect("H3 wire bytes");
    decoder.ingest(&capacity).expect("capacity input");
    let feedback = Id::new(6).expect("decoder id");
    Receive::new(&mut sender)
        .append(feedback, &[3], Boundary::More)
        .expect("decoder stream prefix");
    for ordinal in 0..16 {
        let name = format!("x-{ordinal}");
        Send::new(&mut sender)
            .headers(
                Id::ZERO,
                [entry(name.as_bytes(), b"v").expect("field fixture")],
                Boundary::More,
            )
            .expect("literal section");
        while let Some(write) = sender.events().poll_write().expect("write") {
            if write.stream_id() == id {
                decoder
                    .ingest(&write.try_bytes().expect("H3 wire bytes"))
                    .expect("insertion");
            }
        }
        assert_eq!(decoder.insert_count(), ordinal + 1);
        Receive::new(&mut sender)
            .append(feedback, &[1], Boundary::More)
            .expect("insertion receipt");
    }
    Send::new(&mut sender)
        .headers(Id::ZERO, [literal!(entry(b"x-15", b"v"))], Boundary::More)
        .expect("dynamic section");
    let wire = sender
        .events()
        .poll_write()
        .expect("header")
        .expect("header")
        .try_bytes()
        .expect("H3 wire bytes");
    let block = match Payload::parse(&wire, 256).expect("frame") {
        (Payload::Headers(block), _) => Some(block),
        _ => None,
    }
    .expect("headers");
    let fields = decoder
        .decode(block)
        .expect("peer maximum decodes wrapped reference");
    assert!(
        fields
            .iter()
            .eq([literal!(entry(b"x-15", b"v")).as_record()])
    );
}

#[test]
fn never_index_forward() {
    let mut decoder = Decoder::try_dynamic(256, 256).expect("decoder");
    decoder
        .ingest(b"\x3f\xe1\x01\x41x\x01y")
        .expect("table entry");
    let fields = decoder
        .decode(b"\x02\x80\x08\x01z")
        .expect("never-index literal");
    assert!(
        fields.iter().eq([literal!(entry(b"x", b"z"))
            .with_index(Indexing::Never)
            .as_record()])
    );
    for encoded in [
        b"\x02\x00\x60\x01z".as_slice(),
        b"\x00\x00\x31x\x01z".as_slice(),
    ] {
        let fields = decoder.decode(encoded).expect("other literal forms");
        assert!(
            fields.iter().eq([literal!(entry(b"x", b"z"))
                .with_index(Indexing::Never)
                .as_record()])
        );
    }
    let mut encoder = Encoder::try_table(256).expect("forward encoder");
    encoder.set_blocked(1);
    encoder
        .encode_for(0, [literal!(entry(b"x", b"z"))])
        .expect("seed matching entry");
    drop(encoder.take_wire());
    let section = encoder
        .encode_for(
            4,
            fields
                .iter()
                .map(|field| {
                    entry(field.name, field.value)
                        .expect("field fixture")
                        .with_index(field.indexing)
                })
                .collect::<Vec<_>>(),
        )
        .expect("forward never-index field");
    assert_eq!(section.lines()[0] & 0x30, 0x30);
    assert!(encoder.take_wire().is_empty());
    let source = Generated(
        literal!(Lower::try_bytes(b"x")),
        literal!(Value::try_bytes(b"z")),
        Indexing::Never,
    );
    let section = encoder
        .encode_for(8, source)
        .expect("value never-index field");
    assert_eq!(section.lines()[0] & 0x30, 0x30);

    let mut conn = Connection::<_, _, block::Response>::with_config(options::Config {
        qpack: options::Qpack {
            decoder: options::Decode {
                table_bytes: 256,
                blocked_streams: 1,
            },
            ..Default::default()
        },
        ..Default::default()
    })
    .expect("connection");
    Send::new(&mut conn)
        .headers(Id::ZERO, Authority, Boundary::End)
        .expect("originating request");
    Receive::new(&mut conn)
        .append(
            Id::new(3).expect("encoder id"),
            b"\x02\x3f\xe1\x01\x41x\x01y".to_vec(),
            Boundary::More,
        )
        .expect("encoder input");
    next_event(&mut conn).expect("insertion processed");
    Receive::new(&mut conn)
        .append(
            Id::ZERO,
            b"\x01\x06\x02\x80\xd9\x08\x01z".to_vec(),
            Boundary::More,
        )
        .expect("response input");
    let fields = match next_event(&mut conn).expect("planned never-index literal") {
        Some(Event::Headers { head, .. }) => Some(head.into_parts().0),
        _ => None,
    }
    .expect("headers");
    assert_eq!(
        fields
            .iter()
            .find(|field| field.name == b"x")
            .expect("literal field")
            .indexing,
        Indexing::Never
    );
}

#[test]
fn cancel_without_refs() {
    for mut encoder in [
        Encoder::new(),
        Encoder::try_table(256).expect("dynamic encoder"),
    ] {
        encoder
            .encode_for(0, [literal!(entry(b":status", b"200"))])
            .expect("static section");
        let mut cancel = Vec::new();
        assert!(
            Instruction::StreamCancellation { stream_id: 0 }
                .try_encode(&mut cancel)
                .is_ok()
        );
        assert_eq!(encoder.ingest(&cancel), Ok(cancel.len()));
        let mut ack = Vec::new();
        assert!(
            Instruction::SectionAcknowledgment { stream_id: 0 }
                .try_encode(&mut ack)
                .is_ok()
        );
        assert_eq!(
            encoder.ingest(&ack),
            Err(stream::Error::UnknownSection { stream_id: 0 })
        );
    }
}

#[test]
fn initial_capacity_zero() {
    let mut conn = Connection::<_, _, block::Plan>::with_config(options::Config {
        qpack: options::Qpack {
            decoder: options::Decode {
                table_bytes: 256,
                blocked_streams: 1,
            },
            ..Default::default()
        },
        ..Default::default()
    })
    .expect("connection");
    let result = Receive::new(&mut conn)
        .append(
            Id::new(2).expect("encoder id"),
            b"\x02\x41x\x01y".to_vec(),
            Boundary::More,
        )
        .and_then(|()| next_event(&mut conn));
    assert!(result.is_err_and(|error| error.code::<false>() == ErrorCode::QpackEncoderStream));
}

#[test]
fn bounded_payload_error() {
    let short = varint::Error::Underflow {
        actual: 0,
        required: 1,
    };
    assert!(
        matches!(Payload::parse(b"\x07\x00", 256), Err(ParseError::PayloadInteger(error)) if error == short)
    );
    let mut conn = Connection::<_, _, block::Plan>::new().expect("connection");
    Receive::new(&mut conn)
        .append(
            Id::new(2).expect("control id"),
            b"\x00\x04\x02\x40".to_vec(),
            Boundary::More,
        )
        .expect("partial settings payload");
    let error = Receive::new(&mut conn)
        .append(
            Id::new(2).expect("control id"),
            b"\x01\xc0".to_vec(),
            Boundary::More,
        )
        .and_then(|()| next_event(&mut conn))
        .err();
    let expected = Error::Parse(ParseError::PayloadInteger(short));
    assert_eq!(expected.code::<false>(), ErrorCode::Payload);
    assert_eq!(error, Some(expected), "bounded settings integer");
}

#[test]
fn reserved_frames() {
    for kind in [2, 6, 8, 9] {
        assert!(matches!(
            Payload::parse(&[kind, 0], 256),
            Err(ParseError::ReservedFrame { .. })
        ));
        let mut conn = Connection::<_, _, block::Plan>::new().expect("connection");
        let result = Receive::new(&mut conn)
            .append(Id::ZERO, vec![kind, 0], Boundary::More)
            .and_then(|()| next_event(&mut conn));
        assert!(result.is_err_and(|error| error.code::<false>() == ErrorCode::FrameUnexpected));
    }
    assert!(matches!(
        Payload::parse(&[0x21, 0], 256),
        Ok((Payload::Unknown { .. }, 2))
    ));
}

#[test]
fn discarded_value_grammar() {
    for encoding in [Encoding::Plain, Encoding::Huffman] {
        let Wire(wire) = Wire::try_bad(encoding).expect("invalid literal fixture");
        let mut conn: Connection<'_, rules::Discard, rules::RejectPush, block::Plan> =
            plan::Config::new(Default::default())
                .expect("plan")
                .build::<_, _, block::Plan>()
                .expect("connection");
        Receive::new(&mut conn)
            .append(Id::ZERO, wire, Boundary::More)
            .expect("literal field section");
        assert!(conn.malformed(Id::ZERO).expect("poll request"));
    }
}

#[test]
fn indexed_value_grammar() {
    let (code, block) = qpack::Instruction::bad_indexed().expect("invalid indexed fixture");
    let mut conn: Connection<'_, rules::Discard, rules::RejectPush, block::Plan> =
        plan::Config::new(options::Config {
            qpack: options::Qpack {
                decoder: options::Decode {
                    table_bytes: 256,
                    blocked_streams: 1,
                },
                ..Default::default()
            },
            ..Default::default()
        })
        .expect("plan")
        .build::<_, _, block::Plan>()
        .expect("connection");
    Receive::new(&mut conn)
        .append(Id::new(2).expect("encoder id"), code, Boundary::More)
        .expect("table input");
    next_event(&mut conn).expect("table updated");

    let mut wire = Vec::new();
    Payload::encode(frame::TYPE_HEADERS, &block, &mut wire).expect("headers");
    Receive::new(&mut conn)
        .append(Id::ZERO, wire, Boundary::More)
        .expect("indexed field section");
    assert!(conn.malformed(Id::ZERO).expect("poll request"));
}

#[test]
fn decoder_stream_progress() {
    let mut encoder = Encoder::new();
    assert_eq!(encoder.ingest(b"\x40\x7f"), Ok(1));
    assert_eq!(encoder.ingest(b"\x7f\x00"), Ok(2));
    assert!(matches!(
        Instruction::decode(b"\x00"),
        Err(stream::Error::ZeroIncrement)
    ));
    assert!(
        Instruction::decode(b"\x01")
            == Ok(Some((
                Instruction::InsertCountIncrement {
                    increment: NonZero::<u64>::MIN
                },
                1,
            )))
    );
}
