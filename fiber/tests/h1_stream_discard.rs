pub mod common;

use std::{net::Shutdown, thread, time::Duration};

use common::{
    route::{body::discard::*, chunked::peer::Peer},
    server::Plan,
};
use dope_test::harness::peer;

#[test]
fn upload_reuse() {
    enum Upload {
        Split,
        Tail,
        Inline,
        Closed,
    }
    use Upload::{Closed, Inline, Split, Tail};

    for (total, upload) in [
        (8 * 1024 * 1024, Split),
        (256 * 1024, Tail),
        (4, Inline),
        (4 * 1024 * 1024, Closed),
    ] {
        let (pair, plan) = Plan::isolated().expect("isolated listener");
        pair.run(
            |context, listener| Plan::serve::<StreamDiscardDispatch>(plan, context, listener),
            |bind| {
                let open = |bind| {
                    let socket = peer::Peer::at(bind)
                        .try_read(Duration::from_secs(5))
                        .expect("response peer");
                    Peer::new(socket)
                };
                let mut peer = open(bind);
                match upload {
                    Split => {
                        let wire = UpReq::wire(total);
                        peer.socket.write_all(&wire[..18]).expect("split head");
                        thread::sleep(Duration::from_millis(20));
                        peer.socket.write_all(&wire[18..]).expect("head and body");
                    }
                    Tail => {
                        let mut wire = UpReq::head(total).into_bytes();
                        wire.resize(wire.len() + 1000, 0x11);
                        peer.socket.write_all(&wire).expect("prefix");
                    }
                    Inline | Closed => {
                        peer.socket
                            .write_all(UpReq::head(total).as_bytes())
                            .expect("head");
                        if matches!(upload, Inline) {
                            peer.socket.write_all(b"tiny").expect("small body");
                        }
                    }
                }
                let (_, count) = peer.try_response().expect("upload response");
                assert_eq!(count, total.to_string().as_bytes());
                let (_, pong) = match upload {
                    Tail => {
                        let mut wire = vec![0x22; total - 1000];
                        wire.extend_from_slice(PING);
                        peer.try_exchange(&wire)
                    }
                    Closed => {
                        drop(peer.buffered);
                        peer.socket
                            .write_all(&vec![0; 128 * 1024])
                            .expect("partial body");
                        peer.socket.shutdown(Shutdown::Both).expect("peer close");
                        open(bind).try_exchange(PING)
                    }
                    _ => peer.try_exchange(PING),
                }
                .expect("ping after drain");
                assert_eq!(pong, b"pong");
            },
        )
        .expect("H1 test server");
    }
}

#[test]
fn deep_pipeline_drains() {
    let (pair, plan) = Plan::isolated().expect("isolated listener");
    pair.run(
        |context, listener| Plan::serve::<StreamDiscardDispatch>(plan, context, listener),
        |bind| {
            const DEPTH: usize = 8;
            const BODY_LEN: usize = 1024 * 1024;

            let mut peer = Peer::new(peer::Peer::at(bind).try_connect().expect("connect"));
            peer.socket
                .write_wait(Some(Duration::from_secs(5)))
                .expect("set pipeline write deadline");
            let body = [0xa5; 64 * 1024];
            let head = UpReq::head(BODY_LEN);
            for _ in 0..DEPTH {
                peer.socket
                    .write_all(head.as_bytes())
                    .expect("write pipelined upload head");
                for _ in 0..BODY_LEN / body.len() {
                    peer.socket
                        .write_all(&body)
                        .expect("write pipelined upload body");
                }
            }

            peer.socket
                .read_wait(Some(Duration::from_secs(5)))
                .expect("set pipeline read deadline");
            let digits = BODY_LEN.to_string();
            for _ in 0..DEPTH {
                let (status, body) = peer.try_response().expect("read pipelined response");
                assert_eq!(status, 200);
                assert_eq!(body, digits.as_bytes());
            }
        },
    )
    .expect("H1 test server");
}
