use crate::common::{
    hpack::{Fields, GET},
    protocol::{
        Session,
        rules::{self, Settings},
        session::{Authority, Frame},
    },
};
use sark_core::http::field::metadata::{
    block::Response,
    map::record::Entry,
    section::rules::{Discard, RejectPush, RetainRaw},
};
use sark_h2::{
    conn::{Association, Error, Protocol},
    frame::Block,
    stream::Id,
};

#[test]
fn rejects_invalid_promises() {
    let [get, http, path, host] = GET;
    let post = Entry::new(b":method", b"POST");
    let https = Entry::new(b":scheme", b"https");
    let foreign = Entry::new(b":authority", b"foreign.example");
    Settings::try_denied::<RejectPush, RetainRaw>(&GET).expect("missing policy");
    for fields in [
        &[post, http, path, host][..],
        &GET[..3],
        &[get, http, path, foreign],
    ] {
        Settings::try_denied::<Authority, RetainRaw>(fields).expect("invalid promise");
    }
    Settings::try_denied::<RejectPush, Discard>(&[
        post,
        https,
        path,
        Entry::new(b":authority", b"example.test"),
    ])
    .expect("POST with discarded fields");
    Settings::try_denied::<rules::Authority, Discard>(&[get, https, path, foreign])
        .expect("foreign authority with discarded fields");
}

#[test]
fn rejects_push_on_idle() {
    let mut conn = Session::<Response, Authority>::try_connect().expect("client");
    let block = Fields::new(&GET).try_encode().expect("GET");
    let push = Frame::new(1, &block)
        .try_push(2, Block::End)
        .expect("promise");
    assert!(matches!(
        conn.ingress().ingest(&push),
        Err(Error::Protocol(Protocol::Association(Association::Idle(id)))) if id == Id::FIRST_CLIENT
    ));
    assert!(conn.state().streams().get(Id::FIRST_SERVER).is_none());
    assert!(conn.next_event().is_none());
}
