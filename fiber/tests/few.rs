use sark_fiber::run;
use std::{io, net};

pub mod common;

#[derive(sark::Server)]
#[server(inputs = net::SocketAddr, policy = run::Public, h1 = *inputs, workers = 1, peers = 8)]
struct Site;

#[sark::routes]
impl Site {
    #[get("/")]
    const HOME: &str = "ok";

    #[get("/held")]
    async fn held() {
        use dope::timer::Span;
        use dope_fiber::time::sleep;
        sleep(Span::NEVER).await;
    }
}

/// on every stream of eight connections a page waits, and none is refused while there is memory for them
#[test]
fn few() -> io::Result<()> {
    use crate::common::Door;
    let door = Door::open(Site::run);
    let mut peers = Vec::new();
    for _ in 0..8 {
        use dope_test::http2::Peer;
        let mut peer = Peer::dial(door.0)?;
        peer.get(1, "/")?;
        peer.answer(1, b"ok")?;
        for id in (3..=201).step_by(2) {
            peer.get(id, "/held")?;
        }
        // the next that comes is the answer to this
        peer.ping()?;
        peers.push(peer);
    }
    Ok(())
}
