pub mod common;

use common::response::*;
use dope_test::alloc::Tracker;
use o3::buffer::{storage::Shared, write::raw::Slice};
use sark::core::{
    http::{
        field::Value,
        payload::{
            Kind, fixed,
            response::{
                dispatch::{self, Emit},
                status::Code,
            },
        },
    },
    literal,
};
use sark_core::json::{Text, writing};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

fn emits<'req, 'd, const N: usize, const H: usize, R>(
    reply: R,
    kind: Kind,
    body: &[u8],
    headers: Option<&[u8; H]>,
) where
    R: Emit<'req, 'd, Kind = dispatch::Sync, Stream = dispatch::Never>,
{
    assert!(R::BODY == kind);
    let mut out = [0; N];
    let mut wire = [0; H];
    let mut fields = Fields {
        out: Slice::new(&mut wire),
    };
    let sink = SliceSink(&mut out, headers.map(|_| &mut fields));
    let (status, len) = Tracker::no_alloc(|| reply.consume(sink)).expect("response body");
    assert_eq!((status, &out[..len]), (Code::OK, body));
    if let Some(expected) = headers {
        assert_eq!(fields.out.as_ref(), expected);
    }
}

#[test]
fn emits_without_allocating() {
    let key = literal!(Value::try_bytes(b"alpha"));
    let response = RawReply {
        status: Code::OK,
        body: RawBody {
            key: key.get(),
            nonce: b"42",
        },
        key,
        owned: Value::new(Shared::try_copy(b"owned").expect("owned header")).expect("valid header"),
    };
    emits::<64, _, _>(
        response,
        Kind::Inline,
        b"alpha:42",
        Some(b"content-type: text/plain\r\ncache-control: no-store\r\npragma: no-cache\r\nx-key: alpha\r\nx-owned: owned\r\n"),
    );
    let response = Reply {
        status: Code::OK,
        body: Body {
            ok: true,
            value: 42,
            shared: Text::try_copy("shared").expect("owned JSON fixture"),
            local: Text::try_copy("shared").expect("local JSON fixture"),
        },
    };
    emits::<128, _, _>(
        response,
        Kind::Inline,
        br#"{"ok":true,"value":42,"shared":"shared","local":"shared"}"#,
        Some(b"content-type: application/json\r\n"),
    );
    for value in [0, usize::MAX] {
        let response = Unsigned {
            status: Code::OK,
            body: value,
        };
        emits::<20, _, _>(
            response,
            Kind::Inline,
            value.to_string().as_bytes(),
            Some(b""),
        );
    }
}

#[test]
fn fixed_shape_stays_exact() {
    emits::<2, 0, _>(
        StaticReply {
            status: Code::OK,
            body: fixed::Body::new(b"ok"),
        },
        Kind::Static,
        b"ok",
        None,
    );

    let value = *b"v";
    emits::<2, _, _>(
        View {
            status: Code::OK,
            body: fixed::Body::new(b"ok"),
            value: Value::try_bytes(&value).expect("borrowed field"),
        },
        Kind::Static,
        b"ok",
        Some(b"x-value: v\r\n"),
    );
}

#[test]
fn size_visits() {
    let exact = Counted {
        bytes: b"{}",
        ..Counted::default()
    };
    let reply = CountedReply {
        status: Code::OK,
        body: &exact,
    };
    assert_eq!(exact.sizes.get(), 0);
    emits::<16, 0, _>(reply, Kind::Inline, exact.bytes, None);
    assert_eq!(exact.sizes.get(), 1);

    let bounded = Counted {
        bytes: b"true",
        ..Counted::default()
    };
    let reply = writing::Response::new(&bounded, bounded.bytes.len());
    emits::<4, 0, _>(reply, Kind::Inline, bounded.bytes, None);
    assert_eq!((bounded.sizes.get(), bounded.writes.get()), (0, 1));
}
