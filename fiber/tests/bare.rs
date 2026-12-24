use sark_fiber::run;
use std::{io, net};

pub mod common;

/// a server without a page
#[derive(sark::Server)]
#[server(inputs = net::SocketAddr, policy = run::Public, h1 = *inputs, workers = 1)]
struct Bare;

#[sark::routes]
impl Bare {
    #[fallback]
    fn miss() -> sark::Status {
        sark::Status::UNPROCESSABLE_CONTENT
    }
}

#[test]
fn bare() -> io::Result<()> {
    use crate::common::Door;
    use dope_test::http::Answer;
    let door = Door::open(Bare::run);
    let mut peer = door.dial()?;
    Answer::ask(&mut peer, "GET /other", "")?.check(422, b"");
    Answer::ask(&mut peer, "CONNECT other:80", "")?.check(404, b"");
    Ok(())
}
