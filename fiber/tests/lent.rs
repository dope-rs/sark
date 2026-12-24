use dope_fiber::ask::part;
use sark_fiber::run;
use std::{cell, io, net, pin, task, time};

pub mod common;

const LIFE: time::Duration = time::Duration::from_secs(20);
const NAMES: [&str; 3] = ["one", "two", "a \"third\" 셋"];

#[derive(sark::Encode)]
struct Row<'l> {
    id: usize,
    name: &'l str,
}

struct Name;

/// a question that lends its row
struct Find<'a>(usize, &'a cell::Cell<u32>);

impl part::Try for Find<'_> {
    type Kind = part::Lends;
    type Part = usize;
    type Good<'l> = Option<Row<'l>>;
    type Owned = Option<Name>;
    type Bad = sark::Error;

    fn step(
        self: pin::Pin<&mut Self>,
        _: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<sark::Result<usize>> {
        self.1.set(self.1.get() + 1);
        task::Poll::Ready(if self.0 == 9 {
            Err(sark::error!(503, "nobody there"))
        } else {
            Ok(self.0)
        })
    }

    fn lend<'l>(
        id: usize,
        _: &mut dope_fiber::Turn<'_>,
        _: dope_fiber::Loan<'l>,
    ) -> sark::Result<Option<Row<'l>>> {
        Ok(NAMES.get(id).map(|name| Row { id, name }))
    }

    fn to_owned(good: Option<Row<'_>>) -> sark::Result<Option<Name>> {
        Ok(good.map(|_| Name))
    }
}

#[derive(sark::Server)]
#[server(inputs = net::SocketAddr, policy = run::Public, h1 = *inputs, workers = 1)]
struct Site {
    #[state(value = sark_fiber::Cache::new(1 << 16, LIFE))]
    names: sark_fiber::Cache<usize, Name>,
    #[state(value = cell::Cell::new(0))]
    asks: cell::Cell<u32>,
}

#[sark::routes]
impl Site {
    #[get("/names/:id")]
    async fn name(&self, id: usize) -> sark::Result<sark_fiber::Entry> {
        use sark::Status;
        let name = self.names.try_get_with(id, Find(id, &self.asks)).await?;
        Ok(name.ok_or(Status::NOT_FOUND)?)
    }

    #[get("/asks")]
    fn asks(&self) -> sark::Text<u32> {
        sark::Text(self.asks.get())
    }
}

/// a lent row is written once, one that is not there is asked for again
#[test]
fn lent() -> io::Result<()> {
    use crate::common::Door;
    use dope_test::http::Answer;
    let site = Door::open(Site::run);
    let mut peer = site.dial()?;
    let mut ask = |path: &str| Answer::ask(&mut peer, &format!("GET {path}"), "");
    for _ in 0..2 {
        ask("/names/1")?.check(200, br#"{"id":1,"name":"two"}"#);
        ask("/names/2")?.check(200, r#"{"id":2,"name":"a \"third\" 셋"}"#.as_bytes());
    }
    ask("/asks")?.check(200, b"2");
    for count in ["3", "4"] {
        ask("/names/3")?.check(404, b"");
        ask("/asks")?.check(200, count.as_bytes());
    }
    ask("/names/9")?.check(503, b"nobody there");
    ask("/names/0")?.check(200, br#"{"id":0,"name":"one"}"#);
    Ok(())
}
