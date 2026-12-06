pub mod common;

use std::ptr;

use common::router::{EchoRequestIdentity, ProbeRouter, ProbeRouterHead, ProbeRouterHeadCause};
use sark_core::{
    decode::{Decode, HeadError},
    manifold::stream::Boundary,
    request::field::Error,
    route,
};
use sark_h2::{
    conn::{event::Event, machine::Connection},
    frame::numbers::ErrorCode,
};
use sark_http::field::metadata::block::{Plan, Response};
use sark_http::field::{
    self, Entry, Lower, Pseudo, Value, metadata::section::storage::Tag, text::IntError,
};

#[test]
fn admitted_content_length() {
    let router = ProbeRouter::new();
    let length = field::literal!(Lower::try_bytes(b"content-length"));
    'case: for (method, path, reversed, last) in [
        (b"GET".as_slice(), b"/probe".as_slice(), false, None),
        (b"FROB", b"/probe", false, None),
        (b"POST", b"/probe?n=9", false, Some(b"07".as_slice())),
        (b"POST", b"/probe?n=x", false, Some(b"07")),
        (b"POST", b"/probe?skip=1&n=9", true, Some(b"07")),
        (b"POST", b"/probe?skip=1&n=x", true, Some(b"07")),
        (b"POST", b"/probe?n=x", false, Some(b"08")),
    ] {
        let mut fields = [
            Entry::pseudo(Pseudo::Method, Value::try_bytes(method).expect("method")),
            Entry::pseudo(Pseudo::Scheme, field::literal!(Value::try_bytes(b"https"))),
            Entry::pseudo(
                Pseudo::Authority,
                field::literal!(Value::try_bytes(b"example.test")),
            ),
            Entry::pseudo(Pseudo::Path, Value::try_bytes(path).expect("path")),
            Entry::new(length, field::literal!(Value::try_bytes(b"7, 7"))),
            Entry::new(
                length,
                Value::try_bytes(last.unwrap_or(b"")).expect("length"),
            ),
        ];
        if reversed {
            fields.swap(0, 3);
        }
        let (fields, boundary) = if last.is_some() {
            (fields.as_slice(), Boundary::More)
        } else {
            (&fields[..4], Boundary::End)
        };
        let mut client = Connection::<Response>::try_new().expect("client");
        let mut server =
            Connection::<Plan, <ProbeRouter as Decode<'_>>::Plan>::try_new().expect("server");
        client
            .streams()
            .headers()
            .request(fields, boundary)
            .expect("request");
        let (first, second) = client.output();
        for bytes in [first, second] {
            let _ = server.ingress().ingest(bytes).expect("request ingress");
        }
        while server.has_event()
            || server
                .ingress()
                .resume()
                .expect("request ingress")
                .is_ready()
        {
            let Some(mut incoming) = server.next_event() else {
                continue;
            };
            // SAFETY: move the head once and release the original slot with its terminal notice.
            let Event::Head {
                stream_id: id,
                head,
                boundary,
            } = (unsafe { incoming.get_mut() })
            else {
                incoming.discard();
                continue;
            };
            let key = (*boundary == Boundary::End).then_some(*id);
            let head = unsafe { ptr::read(head) };
            unsafe { incoming.finish::<false>(key) };
            if last.is_none() {
                assert!(matches!(router.try_head(head), Err(HeadError::NotFound)));
                continue 'case;
            }
            assert_ne!(last, Some(b"08".as_slice()));
            let retained = head
                .fields()
                .iter_from(0)
                .expect("fields")
                .any(|field| field.expect("complete field record").0 == Tag::PATH);
            assert_eq!(retained, reversed);
            let result = router.try_head(head);
            if path.ends_with(b"9") {
                assert!(matches!(result, Ok(ProbeRouterHead::R0000((9,), Some(7)))));
            } else {
                assert!(matches!(
                    result,
                    Err(HeadError::Schema(ProbeRouterHeadCause::R0000(route::Error::Query {
                        field: EchoRequestIdentity::Query0,
                        cause: Error::Integer { start, end, cause: IntError::InvalidByte },
                    }))) if end == Tag::PREFIX_LEN + path.len() && start + 1 == end
                ));
            }
            continue 'case;
        }
        assert_eq!(last, Some(b"08".as_slice()));
        let (first, second) = server.output();
        for bytes in [first, second] {
            let _ = client.ingress().ingest(bytes).expect("response ingress");
        }
        loop {
            if let Some(incoming) = client.next_event() {
                if let Event::StreamReset { error, .. } = incoming.get() {
                    assert_eq!(*error, ErrorCode::ProtocolError);
                    incoming.discard();
                    continue 'case;
                }
                incoming.discard();
            } else {
                assert!(client.ingress().resume().expect("reset on wire").is_ready());
            }
        }
    }
}
