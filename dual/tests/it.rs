pub mod common;

use common::route::{App, Headers};
use dope::{
    core::{
        driver::{route::table::conn::Capacity, settings::claim::Needs},
        io::socket::{Listener, install},
    },
    manifold::app::creation,
    net::BindingError,
};
use dope_quic::runtime::endpoint;
use dope_test::harness::Executor;
use dope_tls::config::keys::Identity;
use o3::base::cell::region::Seed;
use sark_dual::{
    Pair,
    launch::{Bind, Http, Listen as _, Ports, Protocol as _},
    tls::Ext as _,
};
use sark_fiber::{Config, Throughput, run::Log};
use sark_h3::manifold::server::{
    self,
    startup::{BindError, Setup},
};
use std::{
    cell::Cell,
    io,
    net::{Ipv4Addr, UdpSocket},
    num::NonZero,
};

#[test]
fn route_write_limits() {
    for (writes, expected) in [(App::WRITES, 1), (Headers::WRITES, 2)] {
        let mut config = server::Config {
            writes,
            ..server::Config::default()
        };
        config.protocol.egress.write_capacity = 3;
        let setup = Setup::try_new(config).expect("H3 setup");
        let (options, _) = setup
            .transport(NonZero::<usize>::MIN, Default::default())
            .expect("transport");
        assert_eq!(options.params().flow().bidi_count(), expected);
    }
}

#[test]
fn udp_refusal_releases_tcp() {
    let listener = Listener::bind((Ipv4Addr::LOCALHOST, 0).into()).expect("TCP listener");
    let addr = listener.local_addr();
    let _port = UdpSocket::bind(addr).expect("occupy UDP");
    let mut tls = Identity::from_seed(&[7; 32])
        .expect("identity")
        .server()
        .expect("server TLS");
    tls.alpn_protocols = vec![b"h3".to_vec()];
    let limit = Capacity::fixed::<4>();
    let (owner, tcp, wire) = Http::admit(addr, limit, &tls).expect("TCP plan");
    let udp = tls
        .quic(
            addr,
            limit.nonzero(),
            Default::default(),
            Default::default(),
        )
        .expect("UDP plan");
    let plan = Pair {
        tcp: tcp.with_bound(listener),
        udp,
    };
    let layout = Needs::from_tree(&plan)
        .and_then(|needs| needs.resolve::<Throughput>())
        .expect("combined layout");
    Executor((), layout)
        .try_clean(|core, domains, root| {
            let (keys, tcp) = root.split().1.split();
            let mut watch = Pair::default();
            let (watch, _wait) = watch.split();
            let errors = Cell::new(None);
            let ports = Ports {
                owner: &owner,
                plan,
                wire,
                domains,
                keys: Pair {
                    tcp: tcp.rank(),
                    udp: keys.split().0.split().1.rank(),
                },
                watch,
                log: Log(&errors),
                tasks: Config::new(limit.nonzero().get()),
            };
            let cause = Seed::scope(&mut (), |tcp, ()| {
                Seed::scope(&mut (), |udp, ()| {
                    let result = App::attach(&(), core.driver(), ports, tcp.token(), udp.token());
                    result.err().expect("occupied UDP")
                })
            });
            std::assert_matches!(
                cause,
                Bind::H3(BindError::Endpoint(endpoint::BindError::Datagram(
                    creation::Error::Binding(BindingError::Bootstrap(install::Error::System {
                        operation: install::Operation::Bind,
                        fault,
                    }))
                ))) if io::Error::from_raw_os_error(fault.code().get()).kind() == io::ErrorKind::AddrInUse
            );
        })
        .expect("driver retirement");
    drop(Listener::bind(addr).expect("TCP released"));
}
