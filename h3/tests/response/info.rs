use sark_core::http::field::metadata::block;
use sark_h3::{conn::Error, frame};

use crate::common::{
    conn::{build::Fields as _, next_event},
    field::entry,
    message::{Frame as _, promise::Authority},
    stream,
};

use dope_quic::wire::stream::Id;
use sark_core::manifold::stream::Boundary;
use sark_h3::conn::{
    Connection,
    event::Event,
    io::{Receive, Send},
};

#[test]
fn informational_response() {
    let replies = &stream::RESPONSES;
    for (statuses, last) in [
        (&replies[..], Boundary::End),
        (&replies[..1], Boundary::End),
        (&replies[..1], Boundary::More),
    ] {
        let mut conn = Connection::<_, _, block::Response>::new().expect("connection");
        Send::new(&mut conn)
            .headers(Id::ZERO, Authority, Boundary::End)
            .expect("request");
        for (index, status) in statuses.iter().enumerate() {
            let boundary = if index + 1 == statuses.len() {
                last
            } else {
                Boundary::More
            };
            let wire = [entry(b":status", status).expect("status")]
                .try_headers()
                .expect("response");
            let received = Receive::new(&mut conn).append(Id::ZERO, wire, boundary);
            if statuses.len() == 1 && boundary == Boundary::End {
                assert!(matches!(
                    received,
                    Err(Error::MessageMissing { stream_id: 0 })
                ));
            } else {
                received.expect("headers");
                assert!(matches!(next_event(&mut conn).expect("event"),
                    Some(Event::Headers{message,..}) if message.boundary()==boundary));
            }
        }
        if last == Boundary::More {
            let data = [].try_frame(frame::TYPE_DATA).expect("data");
            assert!(matches!(
                Receive::new(&mut conn).append(Id::ZERO, data, Boundary::More),
                Err(Error::FrameUnexpected(_))
            ));
        }
    }
}
