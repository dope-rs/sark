use sark_h3::qpack::encoder::Encoder;

pub mod common;

use dope_quic::wire::stream::Id;
use o3::buffer::pool;
use sark_core::{decode::Decode, manifold::stream::Boundary};
use sark_h3::{
    conn::{
        event::{Event, Rejection},
        io::{Receive, Step},
    },
};
use sark_http::field::{
    self, Entry, Pseudo, Value,
    head::Name,
    metadata::{
        block,
        map::record,
        section::{
            rules,
            state::Decoder,
            storage::{Scratch, Tag},
        },
        strings::Encoding,
    },
};

use crate::common::h3::{Framing, H3PlainRouter, H3Router, Routing};

#[test]
fn retained_range_mismatch() {
    let retained = b"/missingh3";
    let mut backing = pool::Span::try_new(1).expect("seal storage");
    let mut scratch = Scratch::default();
    for (end, expected) in [
        (retained.len(), block::Validation::Valid),
        (retained.len() + 1, block::Validation::Malformed),
    ] {
        let [mut method, mut path, mut protocol] = [(); 3].map(|()| {
            Decoder::h3(
                rules::Kind::Request,
                block::Connect::Disabled,
                <H3Router as Decode>::Plan::default(),
            )
        });
        method.store(
            Name::Path,
            rules::Store::Tagged(Tag::PATH),
            0..end,
            retained,
        );
        for decoder in [&mut method, &mut path, &mut protocol] {
            decoder.inspect::<rules::RejectPush>(
                rules::Inspect::Method,
                Name::Method,
                record::Entry::new(b":method", b"GET").into(),
                retained,
                &[],
            );
        }
        path.store(
            Name::Path,
            rules::Store::Tagged(Tag::PATH),
            0..end,
            retained,
        );
        protocol.store(
            Name::Path,
            rules::Store::Tagged(Tag::PATH),
            0..b"/missing".len(),
            retained,
        );
        protocol.store(
            Name::Protocol,
            rules::Store::Tagged(Tag::PROTOCOL),
            b"/missing".len()..end,
            retained,
        );
        for mut decoder in [method, path, protocol] {
            assert_eq!(
                decoder.seal(&mut backing, &mut scratch).expect("seal"),
                expected,
            );
        }
    }
}

#[test]
fn retains_used_authority() {
    let with = H3Router::new();
    let plain = H3PlainRouter::new();

    assert_eq!(
        with.try_retained()
            .expect("H3 admission")
            .expect("retained header"),
        plain
            .try_retained()
            .expect("H3 admission")
            .expect("retained header")
            + Tag::PREFIX_LEN
            + b"x".len(),
        "authority retention must cost exactly one tagged value and no raw field name",
    );
}

#[test]
fn decodes_huffman_plan() {
    let app = H3Router::new();
    let mut qpack = Encoder::new();
    qpack.set_encoding(Encoding::Huffman);
    let wire = qpack
        .try_frame(Id::ZERO, [
            const { Entry::pseudo(Pseudo::Path, field::literal!(Value::try_bytes(b"/json"))) },
            const { Entry::pseudo(Pseudo::Scheme, field::literal!(Value::try_bytes(b"https"))) },
            const { Entry::pseudo(Pseudo::Authority, field::literal!(Value::try_bytes(b"x"))) },
            const { Entry::pseudo(Pseudo::Method, field::literal!(Value::try_bytes(b"GET"))) },
            const {
                Entry::new(
                    field::literal!(field::Lower::try_bytes(b"x-ignored")),
                    field::literal!(Value::try_bytes(b"discarded huffman value")),
                )
            },
            const {
                Entry::new(
                    field::literal!(field::Lower::try_bytes(b"x-name")),
                    field::literal!(Value::try_bytes(b"alice")),
                )
            },
            const {
                Entry::new(
                    field::literal!(field::Lower::try_bytes(b"content-length")),
                    field::literal!(Value::try_bytes(b"0")),
                )
            },
        ])
        .expect("Huffman request");
    let mut server = app.try_conn().expect("H3 connection");
    Receive::new(&mut server)
        .owned(Id::ZERO, wire, Boundary::End)
        .expect("Huffman ingress");
    let head = loop {
        match server.events().poll_token().expect("H3 request event") {
            Step::Item(Event::Headers { head, .. }) => break head,
            Step::Item(_) | Step::More => {}
            Step::Idle => panic!("missing Huffman head"),
        }
    };
    assert!(head.fields().iter_from(0).expect("retained fields")
        .map(|field| field.expect("retained value").2)
        .eq([&b"/json"[..], b"x", b"alice", b"0"]));
    let head = head.try_request().map_err(|_| ()).expect("request framing");
    assert!(app.try_head(head).is_ok());
}

#[test]
fn rejects_incomplete_and_conflicting_request_fields() {
    let app = H3Router::new();
    let mut qpack = Encoder::new();
    let fields = [
        const { Entry::pseudo(Pseudo::Method, field::literal!(Value::try_bytes(b"GET"))) },
        const { Entry::pseudo(Pseudo::Scheme, field::literal!(Value::try_bytes(b"https"))) },
        const {
            Entry::pseudo(
                Pseudo::Authority,
                field::literal!(Value::try_bytes(b"origin.example")),
            )
        },
        const { Entry::pseudo(Pseudo::Path, field::literal!(Value::try_bytes(b"/json"))) },
        const {
            Entry::new(
                field::literal!(field::Lower::try_bytes(b"host")),
                field::literal!(Value::try_bytes(b"other.example")),
            )
        },
        const {
            Entry::new(
                field::literal!(field::Lower::try_bytes(b"x-name")),
                field::literal!(Value::try_bytes(b"alice")),
            )
        },
    ];
    let mut server = app.try_conn().expect("H3 connection");
    for (id, fields) in [
        (Id::ZERO, &fields[..3]),
        (Id::new(4).expect("request id"), &fields[..]),
    ] {
        let wire = qpack.try_frame(id, fields).expect("H3 frame");
        Receive::new(&mut server)
            .owned(id, wire, Boundary::End)
            .expect("request framing");
        assert!(matches!(
            server.events().poll_token().expect("stream rejection"),
            Step::Item(Event::Rejected {
                stream_id,
                error: Rejection::Malformed {
                    kind: rules::Kind::Request,
                },
            }) if stream_id == id.into()
        ));
    }
    assert!(matches!(
        server
            .events()
            .poll_token()
            .expect("polling a rejected H3 request must succeed"),
        Step::Idle
    ));
}
