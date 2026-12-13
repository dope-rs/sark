use sark_core::http::field::metadata::block::Response;
use sark_core::manifold::client::io::{self, Reject};
use sark_h2::conn::machine::{Connection, streams::Writer};
use sark_h2::{conn::outputs::transfer::Prepared, frame::HEADER_LEN};
use std::ops::ControlFlow;

use crate::common;

#[test]
fn prepared_owner_rollback() {
    use o3::buffer::{pool, storage};
    use sark_core::manifold::stream::Boundary;
    use sark_core::{
        http::field::{Entry, Pseudo, Value},
        literal,
    };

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

#[test]
fn server_build_rollback() {
    use common::{
        body::{self, Peer},
        protocol::conn::{Control, Controls},
        session::{self, Connect},
    };
    use dope_test::harness::server::Pair;
    use o3::buffer::resident::bound;
    use sark_core::manifold::stream::Boundary;
    use sark_h2::{
        conn::event::Event,
        frame::{
            Ack,
            numbers::{ErrorCode, SettingId},
        },
        server::service,
    };
    use std::{convert::Infallible, io::Write, num::NonZero, time::Duration};

    let pair = Pair::bind().expect("H2 listener");
    let bind = pair.addr();
    pair.run(
        move |context, listener| {
            let attempts = session::Attempts::default();
            let plan = body::try_plan(body::LIMITS, bind)
                .expect("H2 server plan")
                .with_streams(NonZero::<usize>::MIN);
            session::try_report(
                plan,
                service::Route::<_, bound::Unbounded>::new(&attempts),
                &attempts,
                context,
                listener,
            )
            .expect("H2 server resources");
            let size = session::PAYLOAD.len();
            let (needed, written) = attempts.short.get().expect("body length").into_parts();
            assert_eq!((needed.get(), written), (size, 1));
            let (needed, room) = attempts.build.get().expect("body build").into_parts();
            assert_eq!((needed.get(), room), (size, size - 1));
            assert!(attempts.rejected.get() && attempts.early.get());
            assert_eq!(attempts.limits.get(), 10);
            assert_eq!(attempts.heads.get(), 11);
            assert_eq!(attempts.writes.get(), 10);
            assert_eq!(attempts.drops.get(), 11);
            Ok::<(), Infallible>(())
        },
        |address| {
            let mut socket = address
                .try_connect(Duration::from_secs(3))
                .expect("H2 peer");
            let mut client = Connection::<Response>::try_new().expect("H2 client");
            let mut input = [0; 4096];
            for (path, code) in [
                (b"/short", ErrorCode::InternalError),
                (b"/build", ErrorCode::EnhanceYourCalm),
            ] {
                let failed = client
                    .try_request(path, b"0", Boundary::End)
                    .expect("response failure request");
                loop {
                    let event = client.try_event(&mut socket, &mut input).expect("H2 input");
                    match *event.get() {
                        Event::StreamReset {
                            stream_id: key,
                            error,
                            ..
                        } => {
                            assert_eq!((key.id(), error), (failed, code));
                            event.discard();
                            break;
                        }
                        Event::Head { .. } | Event::Data { .. } | Event::Trailers { .. } => {
                            panic!("uncommitted response");
                        }
                        _ => {
                            event.discard();
                        }
                    }
                }
            }
            let next = client
                .try_request(b"/next", b"0", Boundary::End)
                .expect("reuse stream slot");
            assert_eq!(
                client.try_read(&mut socket, next).expect("H2 response"),
                session::PAYLOAD
            );
            let window = SettingId::InitialWindowSize as u16;
            let limit = SettingId::MaxHeaderListSize as u16;
            let settings = Controls::new(Ack::Required)
                .try_settings(&[(window, u16::MAX.into())])
                .expect("full inline credit");
            socket.write_all(&settings).expect("advertise full credit");
            for path in [b"/tiny".as_slice(), b"/bounded"] {
                let id = client
                    .try_request(path, b"0", Boundary::End)
                    .expect("full credit request");
                assert_eq!(
                    client.try_read(&mut socket, id).expect("H2 body"),
                    session::TINY
                );
            }
            for (grant, path, body) in [
                (0, b"/tiny".as_slice(), session::TINY),
                (1, b"/tiny", session::TINY),
                (2, b"/fallback", &session::PAYLOAD),
            ] {
                let settings = Controls::new(Ack::Required)
                    .try_settings(&[(window, grant)])
                    .expect("stream credit");
                socket.write_all(&settings).expect("advertise credit");
                let id = client
                    .try_request(path, b"0", Boundary::End)
                    .expect("limited request");
                let mut prefix = Vec::new();
                loop {
                    let event = client.try_event(&mut socket, &mut input).expect("H2 input");
                    match *event.get() {
                        Event::Head {
                            stream_id: seen,
                            boundary: Boundary::More,
                            ..
                        } if seen == id => {
                            event.discard().ping(body::PROBE).expect("credit barrier");
                            continue;
                        }
                        Event::Data {
                            stream_id: seen,
                            ref data,
                            boundary: Boundary::More,
                        } if seen == id => {
                            prefix.extend(data.chunks().flatten().copied());
                        }
                        Event::Ping {
                            ack: Ack::Complete,
                            opaque: body::PROBE,
                        } => {
                            event.discard();
                            break;
                        }
                        Event::SettingsAck => {}
                        _ => panic!("unexpected response before credit"),
                    }
                    event.discard();
                }
                assert_eq!(prefix, body[..grant as usize]);
                let rest = &body[grant as usize..];
                let window = Control::new(id.into_u32())
                    .try_window(rest.len() as u32)
                    .expect("remaining stream credit");
                socket.write_all(&window).expect("release credit");
                assert_eq!(client.try_read(&mut socket, id).expect("H2 suffix"), rest);
            }
            let settings = Controls::new(Ack::Required)
                .try_settings(&[(limit, 48)])
                .expect("header limit");
            socket.write_all(&settings).expect("advertise header limit");
            let denied = client
                .try_request(b"/tiny", b"0", Boundary::End)
                .expect("header rejection request");
            assert_eq!(
                client.try_reset(&mut socket, denied).expect("header reset"),
                ErrorCode::EnhanceYourCalm
            );
            let settings = Controls::new(Ack::Required)
                .try_settings(&[(window, session::PAYLOAD.len() as u32), (limit, 1024)])
                .expect("restore peer limits");
            socket.write_all(&settings).expect("admit empty response");
            let empty = client
                .try_request(b"/empty", b"0", Boundary::End)
                .expect("bounded empty request");
            loop {
                let event = client.try_event(&mut socket, &mut input).expect("H2 input");
                if !matches!(event.get(), Event::SettingsAck) {
                    assert!(matches!(
                        *event.get(),
                        Event::Head {
                            stream_id: seen,
                            boundary: Boundary::End,
                            ..
                        } if seen == empty
                    ));
                    event.discard();
                    break;
                }
                event.discard();
            }
            let early = client
                .try_request(b"/early", b"0", Boundary::End)
                .expect("informational reply");
            assert_eq!(
                client.try_reset(&mut socket, early).expect("early reset"),
                ErrorCode::InternalError
            );
        },
    )
    .expect("H2 rollback");
}
