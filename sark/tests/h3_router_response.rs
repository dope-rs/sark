use sark_h3::qpack::encoder::Encoder;

pub mod common;

use dope_quic::wire::stream::Id;
use sark_core::{decode::Decode, manifold::stream::Boundary};
use sark_h3::conn::{
    event::{Event, Rejection},
    io::{Receive, Step},
};
use sark_http::field::{
    self, Entry, Pseudo, Value,
    metadata::{section::storage::Tag, strings::Encoding},
};
use sark_http::literal;

use crate::common::h3::{Framing, H3PlainRouter, H3Router, Routing};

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
        .try_frame(
            Id::ZERO,
            [
                const { Entry::pseudo(Pseudo::Path, literal!(Value::try_bytes(b"/json"))) },
                const { Entry::pseudo(Pseudo::Scheme, literal!(Value::try_bytes(b"https"))) },
                const { Entry::pseudo(Pseudo::Authority, literal!(Value::try_bytes(b"x"))) },
                const { Entry::pseudo(Pseudo::Method, literal!(Value::try_bytes(b"GET"))) },
                const {
                    Entry::new(
                        literal!(field::Lower::try_bytes(b"x-ignored")),
                        literal!(Value::try_bytes(b"discarded huffman value")),
                    )
                },
                const {
                    Entry::new(
                        literal!(field::Lower::try_bytes(b"x-name")),
                        literal!(Value::try_bytes(b"alice")),
                    )
                },
                const {
                    Entry::new(
                        literal!(field::Lower::try_bytes(b"content-length")),
                        literal!(Value::try_bytes(b"0")),
                    )
                },
            ],
        )
        .expect("Huffman request");
    let mut server = app.try_conn().expect("H3 connection");
    Receive::new(&mut server)
        .append(Id::ZERO, wire, Boundary::End)
        .expect("Huffman ingress");
    let head = loop {
        match server.events().poll_token().expect("H3 request event") {
            Step::Item(Event::Headers { head, .. }) => break head,
            Step::Item(_) | Step::More => {}
            Step::Idle => panic!("missing Huffman head"),
        }
    };
    assert!(
        head.fields()
            .iter_from(0)
            .expect("retained fields")
            .map(|field| field.expect("retained value").2)
            .eq([&b"/json"[..], b"x", b"alice", b"0"])
    );
    assert!(app.try_head(head).is_ok());
}

#[test]
fn rejects_malformed_fields() {
    let app = H3Router::new();
    let mut qpack = Encoder::new();
    let fields = [
        const { Entry::pseudo(Pseudo::Method, literal!(Value::try_bytes(b"GET"))) },
        const { Entry::pseudo(Pseudo::Scheme, literal!(Value::try_bytes(b"https"))) },
        const {
            Entry::pseudo(
                Pseudo::Authority,
                literal!(Value::try_bytes(b"origin.example")),
            )
        },
        const { Entry::pseudo(Pseudo::Path, literal!(Value::try_bytes(b"/json"))) },
        const {
            Entry::new(
                literal!(field::Lower::try_bytes(b"host")),
                literal!(Value::try_bytes(b"other.example")),
            )
        },
        const {
            Entry::new(
                literal!(field::Lower::try_bytes(b"x-name")),
                literal!(Value::try_bytes(b"alice")),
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
            .append(id, wire, Boundary::End)
            .expect("request framing");
        assert!(matches!(
            server.events().poll_token().expect("stream rejection"),
            Step::Item(Event::Rejected {
                stream_id,
                error: Rejection::Malformed {
                    kind: sark_h3::conn::Kind::Request,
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
