use sark_fiber::run;
use std::{io, net};

pub mod common;

/// a layer over all pages, those that wait for nothing and the fallback too
#[derive(sark::Server)]
#[server(inputs = net::SocketAddr, policy = run::Public, h1 = *inputs, workers = 1)]
struct Gate;

#[sark::routes]
#[layer(Self::first)]
impl Gate {
    #[sark::layer]
    fn first(&self, #[query] n: u32) -> sark::Result<u32> {
        Ok(n + 1)
    }

    #[sark::layer]
    async fn next(&self, id: u32) -> sark::Result<String> {
        use dope::timer::Span;
        use dope_fiber::time::sleep;
        sleep(Span::ms(1)).await;
        if id == 1 {
            return Err(sark::Status::UNAUTHORIZED.into());
        }
        Ok(id.to_string())
    }

    #[get("/")]
    #[layer(Self::next)]
    fn show(&self, user: String) -> String {
        user
    }

    #[get("/fixed")]
    #[layer(Self::next)]
    const FIXED: &str = "fixed";

    #[fallback]
    const ELSE: sark::Status = sark::Status::IM_A_TEAPOT;
}

#[test]
fn gate() -> io::Result<()> {
    use crate::common::Door;
    let door = Door::open(Gate::run);
    let mut peer = door.dial()?;
    for (path, status, want) in [
        ("/?n=2", 200, "3"),
        ("/?n=0", 401, ""),
        ("/?n=a", 422, "invalid n"),
        ("/fixed?n=1", 200, "fixed"),
        ("/fixed?n=0", 401, ""),
        ("/else?n=1", 418, ""),
        ("/else?n=a", 422, "invalid n"),
    ] {
        use dope_test::http::Answer;
        let answer = Answer::ask(&mut peer, &format!("GET {path}"), "")?;
        answer.check(status, want.as_bytes());
    }
    Ok(())
}
