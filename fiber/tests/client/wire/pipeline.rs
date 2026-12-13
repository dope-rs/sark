use crate::common;
use dope_fiber::session::Drive as _;

use common::client::Shutdown;
use common::client::{
    config::FLAVORS,
    response::{framing, head::PIPELINED_RESPONSES},
    runtime::{
        cases::{Flavor, Request, events, pipeline},
        origins,
        peer::{self, Conn},
    },
};
use dope_test::harness::peer::AcceptScript;
use o3::buffer::raw::Chunks as _;
use sark_client::config::Config;

#[test]
fn pipelined_request() {
    for flavor in FLAVORS {
        use common::client::runtime::peer::Error;
        AcceptScript::with(
            |acceptor| {
                let conn_io = acceptor.accept().map_err(Error::Io)?;
                let mut conn = Conn::new(&conn_io);
                for expected in [("HEAD", "/head"), ("GET", "/get")] {
                    let request = conn.try_request()?.expect("pipelined request");
                    assert_eq!((request.method(), request.target()), expected);
                }
                conn.write_all(PIPELINED_RESPONSES).map_err(Error::Io)?;
                Ok::<_, Error>(())
            },
            |peer| {
                let (head, get) = pipeline::Capture::run(flavor, peer.addr(), &mut Shutdown)
                    .expect("HTTP client execution");
                assert_eq!((head.data, head.trailers), (0, 0));
                assert_eq!((head.early_hints, head.status), (1, Some(200)));
                assert_eq!((get.informational, get.trailers), (0, 0));
                assert_eq!(
                    (get.status, get.body.as_slice()),
                    (Some(201), b"ok".as_slice())
                );
                peer.finish()
                    .expect("peer thread")
                    .expect("finish pipelined HEAD peer");
            },
        )
        .expect("spawn pipelined HEAD peer");
    }
}

#[test]
fn orders_informational() -> Result<(), peer::Run> {
    peer::Reply::Wire(&["/continue", "/continue-buffered"], framing::INFO).run(|addr| {
        let observed = events::Capture::read(addr, "/continue").expect("HTTP client execution");
        assert_eq!(observed.status, 200);
        assert_eq!(observed.body, b"ok");
        assert_eq!(observed.trailers, 0);
        assert_eq!(observed.info, 1);

        Request::get(
            Flavor::Fixed,
            addr,
            Config::try_new("127.0.0.1").expect("HTTP host allocation"),
            "/continue-buffered",
        )
        .run(|result| {
            let response = result.expect("HTTP response");
            assert_eq!(response.status().as_u16(), 200);
            assert!(response.chunks().flatten().eq(b"ok"));
        })
        .expect("drive request fixture");
        origins::Plan::new(Config::new(addr.to_string()), 2, 1, 2)
            .expect("dynamic client plan")
            .enter(
                (),
                |app| {
                    let response = app
                        .app
                        .drive((), app.handle.get("/continue-buffered"))
                        .expect("drive HTTP request")
                        .expect("HTTP response");
                    assert_eq!(response.status().as_u16(), 200);
                    assert!(response.chunks().flatten().eq(b"ok"));
                },
                &mut Shutdown,
            )
            .expect("HTTP client execution");
    })
}
