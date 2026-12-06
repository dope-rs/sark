pub mod common;

use common::response::*;
use dope_test::alloc::Tracker;
use sark::http::{
    field::Value,
    literal,
    o3::buffer::{storage::Shared, write::raw::Slice},
    payload::response::{dispatch::Emit, status::Code},
};
use sark_json::Text;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn writes_borrowed_body() {
    let key = literal!(Value::try_bytes(b"alpha"));
    let nonce = &b"42"[..];
    let response = RawReply {
        status: Code::OK,
        body: RawBody {
            key: key.get(),
            nonce,
        },
        key,
        owned: Value::new(Shared::try_copy(b"owned").expect("owned header")).expect("valid header"),
    };
    let mut out = [0u8; 64];
    const EXPECTED: &[u8] = b"content-type: text/plain\r\ncache-control: no-store\r\npragma: no-cache\r\nx-key: alpha\r\nx-owned: owned\r\n";
    let mut wire = [0; EXPECTED.len()];
    let mut fields = Fields {
        out: Slice::new(&mut wire),
    };

    let (written, (allocs, _)) = Tracker::usage(|| {
        Emit::<'_, '_, ()>::consume(response, SliceSink(&mut out, Some(&mut fields)))
    });
    assert_eq!(allocs, 0);
    assert_eq!(written.expect("encoded body"), (Code::OK, 8));
    assert_eq!(&out[..8], b"alpha:42");
    assert_eq!(fields.out.as_ref(), EXPECTED);
}

#[test]
fn writes_json_no_alloc() {
    let shared = Text::try_copy("shared").expect("owned JSON fixture");
    let local = Text::try_copy("shared").expect("local JSON fixture");
    let response = Reply {
        status: Code::OK,
        body: Body {
            ok: true,
            value: 42,
            shared,
            local,
        },
    };
    let mut out = [0u8; 128];
    const EXPECTED: &[u8] = b"content-type: application/json\r\n";
    let mut wire = [0; EXPECTED.len()];
    let mut fields = Fields {
        out: Slice::new(&mut wire),
    };

    let (written, (allocs, _)) = Tracker::usage(|| {
        Emit::<'_, '_, ()>::consume(response, SliceSink(&mut out, Some(&mut fields)))
    });
    let (status, written) = written.expect("json body");
    assert_eq!(status, Code::OK);
    assert_eq!(allocs, 0);
    assert_eq!(fields.out.as_ref(), EXPECTED);
    assert_eq!(
        &out[..written],
        br#"{"ok":true,"value":42,"shared":"shared","local":"shared"}"#
    );
}

#[test]
fn writes_unsigned_no_alloc() {
    for value in [0, usize::MAX] {
        let expected = value.to_string();
        let mut out = [0u8; 20];
        let mut fields = Fields {
            out: Slice::new(&mut []),
        };
        let (written, (allocs, _)) = Tracker::usage(|| {
            Emit::<'_, '_, ()>::consume(
                Unsigned {
                    status: Code::OK,
                    body: value,
                },
                SliceSink(&mut out, Some(&mut fields)),
            )
        });
        let (status, written) = written.expect("unsigned json body");
        assert_eq!(status, Code::OK);
        assert_eq!(allocs, 0);
        assert!(fields.out.is_empty());
        assert_eq!(&out[..written], expected.as_bytes());
    }
}

#[test]
fn visits_length_once() {
    let counts = Counted {
        bytes: b"{}",
        ..Counted::default()
    };
    let response = CountedReply {
        status: Code::OK,
        body: &counts,
    };
    assert_eq!(counts.sizes.get(), 0);

    let mut out = [0u8; 16];
    let (status, written) =
        Emit::<'_, '_, ()>::consume(response, SliceSink(&mut out, None)).expect("counted body");
    assert_eq!(status, Code::OK);
    assert_eq!(&out[..written], b"{}");
    assert_eq!(counts.sizes.get(), 1);
}
