//! nobody waits for a write longer than for anything else

pub mod common;

use dope::timer;
use dope_fiber::file;
use sark_fiber::run;
use std::{cell, io, net, path};

struct Inputs {
    door: net::SocketAddr,
    root: path::PathBuf,
}

struct Quick;

impl run::Policy for Quick {
    type Base = run::Public;
    const TIMEOUT: timer::Span = timer::Span::ms(500);
}

#[derive(sark::Server)]
#[server(inputs = Inputs, policy = Quick, workers = 1, h1 = inputs.door)]
struct Site {
    #[state(value = cell::Cell::new(0))]
    live: cell::Cell<u32>,
    #[resource(from = inputs.root)]
    dir: file::Dir,
}

#[sark::routes]
impl Site {
    #[get("/count")]
    fn count(&self) -> String {
        self.live.get().to_string()
    }

    /// a write that waits, for `held` is a pipe
    #[post("/change")]
    async fn change(&self) -> sark::Result<()> {
        use dope_test::Live;
        let _live = Live::new(&self.live);
        self.dir.append("held").await?.send(b"x").await?;
        Ok(())
    }
}

#[test]
fn limit() -> io::Result<()> {
    use crate::common::{Door, Pipe};
    use std::{io::Write as _, time::Instant};
    let root = Door::home("limit")?;
    let held = Pipe::new(root.join("held"))?;
    let door = Door::open(|door| Site::run(Inputs { door, root }));
    let mut watch = door.dial()?;
    let mut peer = door.dial()?;
    let start = Instant::now();
    let mut until = |want: &[u8]| {
        use dope_test::http::Answer;
        while Answer::ask(&mut watch, "GET /count", "")
            .expect("count")
            .body
            != want
        {
            use crate::common::LATE;
            assert!(start.elapsed() < LATE, "it holds its place");
        }
    };
    peer.write_all(b"POST /change HTTP/1.1\r\nHost: a\r\nContent-Length: 0\r\n\r\n")?;
    until(b"1");
    drop(peer);
    until(b"0");
    let took = timer::Span::from(start.elapsed());
    assert!(
        took >= <Quick as run::Policy>::TIMEOUT,
        "dropped with its peer"
    );
    held.free()
}
