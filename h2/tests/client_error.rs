pub mod common;

use common::{
    hpack::Fields,
    protocol::{
        Session,
        conn::Controls,
        length::{BODY, LENGTHS},
        session::{Frame, Wire},
    },
};
use sark_core::manifold::{client::event::Reset, stream::Boundary};
use sark_h2::{
    ClientRole,
    conn::{Error, event::Event, machine::Connection},
    frame::{
        Ack, Block,
        numbers::{ErrorCode, SettingId},
    },
};
use sark_http::field::metadata::map::record::Entry;

#[test]
fn retains_setting_failure() {
    let mut conn = Connection::<ClientRole>::try_new().expect("client connection");
    let peer = Controls::new(Ack::Required)
        .try_settings(&[(SettingId::MaxFrameSize as u16, 15_000)])
        .expect("peer settings");
    assert!(matches!(
        conn.ingress().ingest(&peer),
        Err(Error::Setting {
            id: SettingId::MaxFrameSize,
            value: 15_000,
        })
    ));
}

#[test]
fn resets_bad_length() {
    for (length, expected) in LENGTHS {
        let mut conn = Connection::<ClientRole>::try_new().expect("client connection");
        Session::new(&mut conn).try_prime().expect("peer preface");
        let id = Session::new(&mut conn).try_open().expect("request");
        let (key, _) = conn.status().streams().get(id).expect("request stream");
        let block = Fields::new(&[
            Entry::new(b":status", b"200"),
            Entry::new(b"content-length", length),
        ])
        .try_encode()
        .expect("response block");
        conn.ingress()
            .ingest(
                &Frame::new(id.into_u32(), &block)
                    .try_headers(Boundary::More, Block::End)
                    .expect("response headers"),
            )
            .expect("response ingress");
        assert!(matches!(
            conn.ingress().poll_event(),
            Some(Event::Head { .. })
        ));
        conn.ingress()
            .ingest(
                &Frame::new(id.into_u32(), BODY)
                    .try_padded(Boundary::End, 2)
                    .expect("response DATA"),
            )
            .expect("DATA ingress");
        if expected == BODY.len() as u64 {
            assert!(matches!(
                conn.ingress().poll_event(),
                Some(Event::Data { boundary: Boundary::End, data, .. })
                    if data.contiguous() == Some(BODY)
            ));
        } else {
            assert!(matches!(
                conn.ingress().poll_event(),
                Some(Event::StreamReset { stream_id: stream, error, .. })
                    if stream == key && error.reason() == Reset::Other
            ));
            assert_eq!(
                Wire::new(conn.output().0).try_reset().expect("reset frame"),
                Some((id, ErrorCode::ProtocolError))
            );
        }
        assert!(conn.ingress().poll_event().is_none());
    }
}
