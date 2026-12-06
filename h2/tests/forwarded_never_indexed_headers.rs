pub mod common;

use common::{
    hpack::{Fields, GET},
    protocol::{Session, session::Frame},
};
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    conn::{event::Event, machine::Connection},
    frame::Block,
};
use sark_http::field::Indexing;
use sark_http::field::metadata::block::{Plan, Response};

#[test]
fn forwards_never_indexed() {
    let mut source = Connection::<Plan>::try_new().expect("source connection");
    Session::new(&mut source)
        .try_prime()
        .expect("source preface");
    let block = Fields::new(&GET)
        .try_never()
        .expect("never-indexed literal block");
    let wire = Frame::new(1, &block)
        .try_headers(Boundary::End, Block::End)
        .expect("request frame");
    let _ = source
        .ingress()
        .ingest(&wire)
        .expect("decode never-indexed fields");
    let Some(Event::Head { head: held, .. }) = Session::new(&mut source)
        .try_event()
        .expect("decode request")
    else {
        panic!("retained request fields");
    };
    drop(source);

    let mut forward = Connection::<Response>::try_new().expect("forwarding connection");
    Session::new(&mut forward)
        .try_prime()
        .expect("forwarding preface");
    forward
        .egress()
        .request(&held, Boundary::End)
        .expect("forward retained fields");
    let mut target = Connection::<Plan>::try_new().expect("target connection");
    Session::new(&mut target)
        .try_prime()
        .expect("target preface");
    let _ = target
        .ingress()
        .ingest(forward.protocol().output().0)
        .expect("decode forwarded fields");
    let Some(Event::Head { head: fields, .. }) = Session::new(&mut target)
        .try_event()
        .expect("decode forwarded request")
    else {
        panic!("forwarded request fields");
    };
    assert!(
        fields
            .fields()
            .iter()
            .all(|field| field.indexing == Indexing::Never)
    );
}
