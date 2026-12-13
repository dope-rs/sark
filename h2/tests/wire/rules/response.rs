use crate::common::{
    hpack::Fields,
    protocol::{
        Session,
        rules::Settings,
        session::{Frame, Wire},
    },
};
use sark_core::http::field::metadata::{block::Response, map::record::Entry};
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    conn::event::Event,
    frame::{Block, numbers::ErrorCode},
};

#[test]
fn response_headers() {
    let status = Entry::new(b":status", b"200");
    for (headers, limit, valid) in [
        (&[status][..], None, true),
        (&[status], Some(41), false),
        (&[Entry::new(b"content-type", b"text/plain")], None, false),
        (&[status, Entry::new(b"te", b"trailers")], None, false),
    ] {
        let mut conn = match limit {
            Some(max) => Settings::limited(max).try_connect(),
            None => Session::<Response>::try_connect(),
        }
        .expect("response connection");
        let id = Session::new(&mut conn).try_open().expect("request");
        let block = Fields::new(headers).try_encode().expect("response");
        Session::new(&mut conn)
            .assert_feed(Frame::new(id.into_u32(), &block).try_headers(Boundary::End, Block::End));
        let event = Session::new(&mut conn).try_event().expect("response");
        let wire = Wire::new(conn.protocol().output().0);
        if valid {
            assert!(matches!(event, Some(Event::Head { .. })));
            assert_eq!(wire.try_reset(), Ok(None));
        } else {
            assert!(matches!(event, Some(Event::StreamReset {
                stream_id: stream, error: ErrorCode::ProtocolError, ..
            }) if stream == id));
            wire.assert_reset(id, ErrorCode::ProtocolError);
            assert!(conn.state().streams().get(id).is_none());
        }
    }
}
