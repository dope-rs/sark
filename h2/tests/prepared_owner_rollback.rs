use sark_core::manifold::client::io::{self, Reject};
use sark_h2::conn::machine::{Connection, streams::Writer};
use sark_h2::{conn::outputs::transfer::Prepared, frame::HEADER_LEN};
use sark_http::field::metadata::block::Response;
use std::ops::ControlFlow;

#[test]
fn prepared_owner_rollback() {
    use o3::buffer::{pool, storage};
    use sark_core::manifold::stream::Boundary;
    use sark_http::field::{Entry, Pseudo, Value};
    use sark_http::literal;

    let mut client = Connection::<Response>::try_new().expect("H2 client allocation");
    client.consume(usize::MAX);
    let stream = client
        .egress()
        .request_key(
            [
                Entry::pseudo(Pseudo::Method, literal!(Value::try_bytes(b"POST"))),
                Entry::pseudo(Pseudo::Scheme, literal!(Value::try_bytes(b"http"))),
                Entry::pseudo(Pseudo::Path, literal!(Value::try_bytes(b"/svc/Method"))),
                Entry::pseudo(Pseudo::Authority, literal!(Value::try_bytes(b"localhost"))),
            ],
            Boundary::More,
        )
        .expect("request headers");
    let expected = vec![b'y'; 4096];
    let mut body = storage::Shared::try_copy(&expected).expect("retained payload");
    let sent = Writer::try_parts(
        client.egress(),
        stream,
        b"head!",
        &mut body,
        0,
        Boundary::End,
    )
    .expect("retained protobuf request");
    assert!(matches!(sent, ControlFlow::Continue(n) if n == expected.len() + 5));

    let before = client.protocol().queued();
    for width in [1, 64 * 1024] {
        let cursors = pool::Pool::try_new(1, width).expect("one bounded prefix slot");
        let prefix = cursors.cursor().expect("the fresh pool owns its cursor");
        let prepared = Prepared::try_new(client.egress(), prefix);
        let prepared = prepared
            .ok()
            .expect("queued request must retain its prefix owner");
        drop(prepared);
        assert_eq!(cursors.available(), 1);
        assert_eq!(client.protocol().queued(), before);
    }

    let mut first = [0];
    assert!(
        matches!(client.take_write(&mut first), Ok(io::Output::Buffered(1))),
        "one byte of header progress"
    );
    assert_eq!(client.protocol().queued(), before - 1);
    client.consume(usize::MAX);
    let retained = client.protocol().queued();
    let cursors = pool::Pool::try_new(1, 1).expect("one short prefix slot");
    let prefix = cursors.cursor().expect("the prefix is available");
    let rejected = Prepared::try_new(client.egress(), prefix)
        .err()
        .expect("one byte cannot hold a DATA header");
    assert!(matches!(
        rejected,
        Reject::Failed {
            cause: io::Error::Capacity(_),
            ..
        }
    ));
    if let Reject::Failed {
        cause: io::Error::Capacity(cause),
        prefix,
    } = rejected
    {
        let (required, room) = cause.into_parts();
        assert_eq!(required.get(), HEADER_LEN + 5);
        assert_eq!(room, 1);
        assert!(prefix.is_empty());
        drop(prefix);
    }
    assert_eq!(cursors.available(), 1);
    assert_eq!(client.protocol().queued(), retained);

    let mut prefix = [0; 64 * 1024];
    let write = client.take_write(&mut prefix);
    assert!(
        matches!(write, Ok(io::Output::Split { .. })),
        "the retained request remains queued"
    );
    if let Ok(io::Output::Split {
        prefix_len: len,
        body,
    }) = write
    {
        assert_eq!(&prefix[HEADER_LEN..len], b"head!");
        assert_eq!(body.contiguous(), Some(expected.as_slice()));
    }
    assert_eq!(client.protocol().queued(), 0);
}
