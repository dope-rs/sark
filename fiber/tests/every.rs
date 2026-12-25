pub mod common;

use dope_fiber::file;
use sark_fiber::run;
use std::{cell, io, net, path, time};

#[derive(sark::Server)]
#[server(inputs = net::SocketAddr, policy = run::Public, h1 = *inputs, workers = 1,
         log = ::dope_test::Told)]
struct Site {
    #[resource(from = path::Path::new(env!("CARGO_TARGET_TMPDIR")))]
    home: file::Dir,
    #[state(value = cell::Cell::new(0))]
    runs: cell::Cell<u32>,
    #[state(value = cell::Cell::new(0))]
    long: cell::Cell<u32>,
}

#[sark::routes]
#[layer(Self::open)]
impl Site {
    /// no job goes through a layer, for it has no request
    #[sark::layer]
    fn open(&self) -> sark::Result<()> {
        Ok(())
    }

    #[get("/")]
    fn seen(&self) -> String {
        use dope_test::Told;
        let said = Told::said().concat();
        format!("{} {} {said}", self.runs.get(), self.long.get())
    }

    #[every(seconds = 1)]
    async fn count(&self) -> sark::Result<u8> {
        let runs = self.runs.get() + 1;
        self.runs.set(runs);
        if runs == 2 {
            return Err(sark::error!(500, "not this time"));
        }
        self.home.write("every", b"note").await?;
        let bytes = self.home.read("every", 4).await?;
        assert_eq!(bytes, b"note");
        Ok(bytes[0])
    }

    #[every(seconds = 1)]
    async fn slow(&self) {
        use sark_fiber::time::sleep;
        self.long.set(self.long.get() + 1);
        sleep(time::Duration::from_millis(1500)).await;
    }
}

#[test]
fn grid() -> io::Result<()> {
    use crate::common::Door;
    use dope_test::http::Answer;
    use std::thread::sleep;
    let door = Door::open(Site::run);
    let mut peer = door.dial()?;
    let first = Answer::ask(&mut peer, "GET /", "")?;
    assert_eq!(first.body, b"1 1 ", "each begins at once");
    sleep(time::Duration::from_millis(2300));
    let later = Answer::ask(&mut peer, "GET /", "")?;
    assert_eq!(
        later.body, b"3 2 error count: 500 Internal Server Error: not this time",
        "on the grid, never twice at once, an error is said"
    );
    Ok(())
}
