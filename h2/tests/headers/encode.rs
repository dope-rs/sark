use crate::common::{headers::Frames, protocol::Session};
use o3::buffer::storage::Shared;
use sark_h2::conn::event::Event;

use dope_test::alloc::Tracker;
use o3::{base::cell::region, buffer::resident};
use sark_core::{life::session::Storage, manifold::stream::Boundary};
use sark_h2::conn::{
    config::{Config, Validated},
    machine::Connection,
};
use sark_http::field::metadata::block::{Plan, Response};
use sark_http::field::metadata::section::rules;

use crate::common::headers::{Authority, Generated};

#[test]
fn writes_generated() {
    let mut client = Connection::<Response>::try_new().expect("client allocation");
    client
        .egress()
        .request(Generated(b"direct%value"), Boundary::End)
        .expect("matching generated length");

    let mut server = Connection::<Plan>::try_new().expect("server allocation");
    let _ = server
        .ingress()
        .ingest(client.protocol().output().0)
        .expect("generated request frame");
    let headers = loop {
        let event = Session::new(&mut server)
            .try_event()
            .expect("decode input")
            .expect("request event");
        if let Event::Head { head, .. } = event {
            let (headers, _, _) = head.into_parts();
            break headers;
        }
    };
    assert_eq!(
        headers.get(b"x-generated"),
        Some(b"ZGlyZWN0JXZhbHVl".as_slice())
    );
}

fn check_split<'d, C>(mut conn: Connection<'d, Plan, rules::Discard, C>)
where
    C: Storage + Into<Shared<resident::State<'d>>>,
{
    Session::new(&mut conn).try_prime().expect("preface");
    for id in [1, 3] {
        let (first, second) = Frames::try_new(id)
            .expect("stream")
            .try_split()
            .expect("fragments");
        let start = (id == 3).then(Tracker::begin);
        for part in [first, second] {
            let _ = conn.ingress().ingest(C::from(part)).expect("fragment");
        }
        Session::new(&mut conn)
            .try_finish()
            .expect("terminal response");
        if let Some(sample) = start {
            assert_eq!(sample.finish().allocations, 0);
        }
    }
}

#[test]
fn split_owners() {
    let config = Config::default();
    let plan = Validated::new(config).expect("server configuration");
    check_split::<Shared>(plan.open().expect("server"));
    let mut domain = resident::Domain::new();
    region::Seed::scope(&mut domain, |seed, domain| {
        let budget = domain
            .try_budget(config.inbound_capacity, seed)
            .expect("receive capacity");
        check_split(plan.open().expect("resident server").bound(budget));
    });
}

#[test]
fn owner_frames() {
    let plan = Validated::new(Config::default()).expect("server configuration");
    for batch in [false, true] {
        let mut conn: Connection<Plan, rules::Discard> = plan.open().expect("server");
        Session::new(&mut conn).try_prime().expect("preface");
        for id in [1, 3] {
            let mut owners = Frames::try_new(id)
                .expect("stream")
                .try_owners()
                .expect("headers")
                .into_iter();
            assert!((17..=65).contains(&owners.len()));
            let start = (id == 3).then(Tracker::begin);
            if batch {
                let _ = conn.ingress().ingest_from(&mut owners).expect("owner run");
                assert_eq!(owners.len(), 0);
            } else {
                for owner in owners {
                    let _ = conn.ingress().ingest(owner).expect("owned frame");
                }
            }
            Session::new(&mut conn)
                .try_finish()
                .expect("terminal response");
            if let Some(sample) = start {
                assert_eq!(sample.finish().allocations, 0);
            }
        }
    }
}

#[test]
fn borrowed_allocates_two() {
    let mut conn = Connection::<Plan, rules::Discard>::try_new().expect("server");
    Session::new(&mut conn).try_prime().expect("preface");
    for id in [1, 3] {
        let frames = Frames::try_new(id)
            .expect("stream")
            .try_wire()
            .expect("headers");
        assert!((17..=65).contains(&frames.len()));
        let start = (id == 3).then(Tracker::begin);
        for frame in &frames {
            let _ = conn.ingress().ingest(frame).expect("borrowed frame");
        }
        Session::new(&mut conn)
            .try_finish()
            .expect("terminal response");
        if let Some(sample) = start {
            assert_eq!(sample.finish().allocations, 2);
        }
    }
}

#[test]
fn push_has_no_alloc() {
    let mut conn =
        Connection::<Response, rules::RetainRaw, Shared, Authority>::try_new().expect("client");
    Session::new(&mut conn).try_prime().expect("settings");
    for (id, promised) in [(1, 2), (3, 4)] {
        Session::new(&mut conn).try_start().expect("parent");
        let wire = Frames::try_new(id)
            .expect("stream")
            .try_push(promised)
            .expect("promise");
        let start = (id == 3).then(Tracker::begin);
        let _ = conn.ingress().ingest(wire).expect("push promise");
        assert!(matches!(
            Session::new(&mut conn).try_event().expect("decode"),
            Some(Event::PushPromise { .. })
        ));
        if let Some(sample) = start {
            assert_eq!(sample.finish().allocations, 0);
        }
    }
}
