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

/// a server that takes nothing, with each door in letters
#[derive(sark::Server)]
#[server(
    h1 = "127.0.0.1:0",
    h2c = "[::1]:65535",
    https = "localhost:443",
    h2 = "[fe80::1%7]:8443",
    h3 = "0.0.0.0:443",
    unix = "/run/town.sock",
    tls = dope_tls::Rustls,
    cert = "town.crt",
    key = "town.key"
)]
struct Town;

#[sark::routes]
impl Town {
    #[get("/")]
    const HOME: &str = "a town";
}

#[test]
fn letters() {
    use sark_fiber::run::Server as _;
    let doors = [
        "http://127.0.0.1:0",
        "h2c://[::1]:65535",
        "https://127.0.0.1:443",
        "h2://[fe80::1%7]:8443",
        "h3://0.0.0.0:443",
        "unix:/run/town.sock",
    ];
    let doors = doors.map(|door| door.parse().expect("a door"));
    assert_eq!(Town::doors(&()), doors);
}
