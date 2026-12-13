use sark_http::field::metadata::block;
pub mod common;

use common::{
    conn::{build::Fields as _, next_event},
    field::entry,
    message::{Frame as _, promise::Authority},
};
use dope_quic::{errors::Code, wire::stream::Id};
use o3::buffer::{resident, storage};
use sark_core::{manifold::stream::Boundary, route::fault::Full};
use sark_h3::{
    conn::{
        Connection, CreditMode, Error,
        event::{Event, Origin},
        io::{Receive, Resume, Send},
        options::Config,
    },
    frame::TYPE_DATA,
    link::{Handoff, Status},
};
use sark_http::literal;

#[test]
fn release_payload_budget() {
    let frame = b"12345678".try_frame(TYPE_DATA).expect("data");
    for reset in [false, true] {
        let mut config = Config::default();
        config.protocol.max_frame_bytes = 8;
        config.ingress.retained_bytes = 10;
        let mut conn =
            Connection::<_, _, block::Response>::with_config(config).expect("connection");
        let streams = if reset { &[0, 4][..] } else { &[0][..] };
        for &raw in streams {
            let id = Id::new(raw).expect("stream");
            Send::new(&mut conn)
                .headers(id, Authority, Boundary::End)
                .expect("request");
            let headers = [literal!(entry(b":status", b"200"))]
                .try_headers()
                .expect("headers");
            Receive::new(&mut conn)
                .append(id, headers, Boundary::More)
                .expect("headers");
            let _ = next_event(&mut conn).expect("headers");
            if reset {
                let data = storage::Shared::<resident::State<'_>>::from(
                    storage::Shared::try_copy(&frame).expect("owner"),
                );
                assert!(matches!(
                    Receive::new(&mut conn).hold(id, data, Boundary::End),
                    Handoff::Accepted(Ok(Status::Open))
                ));
                for code in [1, 2] {
                    Receive::new(&mut conn)
                        .reset(id, Some(id.into()), Code::from_u16(code))
                        .expect("reset");
                }
                assert!(matches!(next_event(&mut conn).expect("reset"),
                    Some(Event::Reset { stream_id, error_code, origin: Origin::Transport, released })
                        if stream_id == id.into() && error_code == Code::from_u16(2) && released == frame.len()));
                assert!(next_event(&mut conn).expect("drained").is_none());
            } else {
                Receive::new(&mut conn)
                    .append(id, &frame, Boundary::More)
                    .expect("queued");
                assert_eq!(
                    Receive::new(&mut conn).append(id, &frame, Boundary::More),
                    Err(Error::ReceiveCapacity(Full {
                        used: 8,
                        added: 10,
                        limit: 10
                    }))
                );
                let Some(Event::Data {
                    data: Some(data), ..
                }) = next_event(&mut conn).expect("data")
                else {
                    panic!("payload");
                };
                Receive::new(&mut conn)
                    .append(id, &frame, Boundary::More)
                    .expect("released");
                assert!((&data).into_iter().flatten().eq(b"12345678"));
            }
        }
    }
}

#[test]
fn unknown_stream_budget() {
    let id = Id::new(2).expect("stream");
    for held in [false, true] {
        let mut config = Config::default();
        config.ingress.retained_bytes = 2;
        let mut conn = Connection::<_, _, block::Plan>::with_config(config).expect("connection");
        let tail = storage::Shared::<resident::State<'_>>::from(
            storage::Shared::try_copy(&[0x21]).expect("tail"),
        );
        if held {
            let first = storage::Shared::<resident::State<'_>>::from(
                storage::Shared::try_copy(&[0x40]).expect("first"),
            );
            assert!(matches!(
                Receive::new(&mut conn).hold(id, first, Boundary::More),
                Handoff::Accepted(Ok(Status::Open))
            ));
            assert_eq!(
                Receive::new(&mut conn).append(id, &[0x21], Boundary::More),
                Err(Error::ReceiveState {
                    buffered: 1,
                    held: CreditMode::Held
                })
            );
            assert!(matches!(
                Receive::new(&mut conn).hold(id, tail, Boundary::More),
                Handoff::Accepted(Ok(Status::Open))
            ));
            assert!(matches!(conn.events().poll_credit().expect("credit"),
                Some((stream, 2, Resume::Idle)) if stream == id));
        } else {
            Receive::new(&mut conn)
                .append(id, &[0x40], Boundary::More)
                .expect("partial type");
            assert_eq!(
                Receive::new(&mut conn).append(id, vec![0x21, 9], Boundary::More),
                Err(Error::ReceiveCapacity(Full {
                    used: 1,
                    added: 2,
                    limit: 2
                }))
            );
            Receive::new(&mut conn)
                .append(id, tail, Boundary::More)
                .expect("unknown type");
            Receive::new(&mut conn)
                .append(id, vec![1, 2], Boundary::More)
                .expect("budget reused");
            assert!(conn.events().poll_credit().expect("credit").is_none());
        }
    }
}
