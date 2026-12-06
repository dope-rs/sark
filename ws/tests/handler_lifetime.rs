use std::{
    cell::{Cell, RefCell},
    net::SocketAddr,
};

use dope::{
    core::{
        driver::{
            route::KeyTag,
            settings::{self, claim::Needs},
        },
        io::socket::Backlog,
    },
    manifold,
    manifold::{
        app::{env::quota, receive},
        network::listener::topology::Layout,
        timing,
    },
};
use dope_test::alloc::Tracker;
use sark_ws::server::Config;

pub mod common;
use common::app::Reader;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn plan_borrows_handler() {
    let count = Cell::new(0_usize);
    let failures = RefCell::new(Vec::new());
    let mut path = String::with_capacity(32);
    path.push('/');
    let layout = {
        let config = Config {
            bind: SocketAddr::from(([127, 0, 0, 1], 0)),
            max_connections: 1,
            per_ip: Some(quota::PerIp::fixed::<1>()),
            backlog: Backlog::fixed::<1>(),
            path,
            max_frame_payload: 1024,
            max_message_size: 16 * 1024 * 1024,
        };
        let (root, allocs) = Tracker::usage(|| {
            Tracker::fail_after(0, || {
                config.prepare(Reader {
                    messages: &count,
                    failures: &failures,
                })
            })
        });
        assert_eq!(allocs, (0, 0));
        let (config, _app) = root.expect("nonzero connection capacity");
        let layout = Needs::from_tree(&Layout::<KeyTag<0>, receive::Coupled>::new(
            config.connections(),
        ))
        .and_then(|needs| needs.resolve::<timing::Throughput>())
        .expect("listener resources fit the throughput profile");
        assert_eq!(count.get(), 0);
        layout
    };
    assert!(
        (layout.queue_layout()) == (<manifold::timing::Throughput as settings::Profile>::QUEUES)
    );
    assert!(
        failures.borrow().is_empty(),
        "reader failures: {:?}",
        failures.borrow()
    );
    count.set(9);
    assert_eq!(count.get(), 9);
}
