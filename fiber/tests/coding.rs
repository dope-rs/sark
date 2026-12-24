use dope_test::http2;
use sark_fiber::run;
use std::{io, net, sync, time};

pub mod common;

#[derive(sark::Server)]
#[server(inputs = net::SocketAddr, policy = run::Public, h1 = *inputs, workers = 1)]
struct Site {
    #[state(value = sark_fiber::Cache::new(1 << 20, time::Duration::from_secs(60)))]
    kept: sark_fiber::Cache<u32, Vec<Row>>,
}

#[derive(sark::Encode)]
struct Row {
    id: u32,
    name: &'static str,
}

#[derive(sark::Decode)]
struct Read {
    id: u32,
}

fn rows(count: u32) -> Vec<Row> {
    (0..count)
        .map(|id| Row {
            id,
            name: ["Alpha Gear", "Beta Widget"][id as usize % 2],
        })
        .collect()
}

fn text(count: u32) -> String {
    (0..count)
        .map(|n| format!("line {n} of a text\n"))
        .collect()
}

#[sark::routes]
impl Site {
    #[get("/rows/:count")]
    fn rows(count: u32) -> Vec<Row> {
        rows(count)
    }

    #[get("/kept/:count")]
    async fn page(&self, count: u32) -> sark::Result<sark_fiber::Entry> {
        self.entry(count).await
    }

    async fn entry(&self, count: u32) -> sark::Result<sark_fiber::Entry> {
        let rows = async {
            use sark::Error;
            Ok::<_, Error>(rows(count))
        };
        self.kept.try_get_with(count, rows).await
    }

    /// an entry is read again as what it was written from, and as nothing else
    #[get("/sum/:count")]
    async fn sum(&self, count: u32) -> sark::Result<sark::Text<u32>> {
        let entry = self.entry(count).await?;
        assert!(entry.json::<Vec<u32>, _>().is_err());
        let rows: Vec<Read> = entry.json()?;
        Ok(sark::Text(rows.iter().map(|row| row.id).sum()))
    }

    #[get("/text/:count")]
    fn text(count: u32) -> String {
        text(count)
    }

    #[post("/sent", limit = 1 << 20)]
    async fn sent(mut body: sark_fiber::Upload) -> sark::Result<String> {
        let mut size = 0;
        while let Some(part) = body.chunk().await? {
            size += part.len();
        }
        Ok(text(size as u32))
    }

    #[get("/bytes/:count")]
    fn bytes(count: u32) -> Vec<u8> {
        text(count).into_bytes()
    }
}

fn plain(path: &str) -> Vec<u8> {
    let (kind, count) = path[1..].split_once('/').expect("path");
    let count = count.parse().expect("count");
    match kind {
        "rows" | "kept" => {
            let rows: Vec<_> = (0..count)
                .map(|id: u32| {
                    let name = ["Alpha Gear", "Beta Widget"][id as usize % 2];
                    format!("{{\"id\":{id},\"name\":\"{name}\"}}")
                })
                .collect();
            format!("[{}]", rows.join(",")).into_bytes()
        }
        _ => text(count).into_bytes(),
    }
}

fn open(coding: &str, body: &[u8]) -> Vec<u8> {
    use dope_test::Brotli;
    use sark::press::Press;
    match coding {
        "gzip" => Press::unpack(body, 1 << 24).expect("gzip"),
        "br" => Brotli::new(body).text().expect("br"),
        _ => body.to_vec(),
    }
}

const CASES: [(&str, &str, &str); 34] = [
    ("/rows/60", "", ""),
    ("/rows/60", "gzip", "gzip"),
    ("/rows/60", "br", "br"),
    ("/rows/60", "gzip, br", "br"),
    ("/rows/60", "gzip, br;q=0.5", "gzip"),
    ("/rows/60", "br, gzip;q=0.5", "br"),
    ("/rows/60", "br, identity;q=0", "br"),
    ("/rows/60", "gzip, identity;q=0", "gzip"),
    ("/rows/60", "identity, br;q=0.5", ""),
    ("/rows/60", "br, *;q=0", "br"),
    ("/rows/2", "br", ""),
    ("/rows/2", "br, identity;q=0", "br"),
    ("/rows/2", "gzip, identity;q=0", "gzip"),
    ("/rows/2", "gzip, br, identity;q=0", "gzip"),
    ("/kept/60", "br", "br"),
    ("/kept/60", "br", "br"),
    ("/kept/60", "gzip", "gzip"),
    ("/kept/60", "gzip, br", "gzip"),
    ("/kept/60", "br, identity;q=0", "br"),
    ("/kept/2", "br, identity;q=0", "br"),
    ("/text/90", "br", "br"),
    ("/text/90", "gzip, br", "gzip"),
    ("/text/90", "br, gzip;q=0.5", "br"),
    ("/text/90", "", ""),
    ("/text/2", "gzip", ""),
    ("/text/2", "gzip, identity;q=0", "gzip"),
    ("/text/2", "br;q=0.1, identity;q=0", "br"),
    ("/text/9000", "br, identity;q=0", "br"),
    ("/text/9000", "gzip, br", "gzip"),
    ("/rows/9000", "br, identity;q=0", "br"),
    ("/rows/9000", "gzip, br", "gzip"),
    ("/bytes/90", "gzip, br", ""),
    ("/bytes/90", "gzip, identity;q=0", "gzip"),
    ("/bytes/2", "br, identity;q=0", "br"),
];

static SITE: sync::LazyLock<common::Door> = sync::LazyLock::new(|| common::Door::open(Site::run));

#[test]
fn one() -> io::Result<()> {
    use dope_test::http::Answer;
    let mut peer = SITE.dial()?;
    for (path, accept, want) in CASES {
        let fields = match accept {
            "" => String::new(),
            _ => format!("Accept-Encoding: {accept}\r\n"),
        };
        let answer = Answer::ask(&mut peer, &format!("GET {path}"), &fields)?;
        assert_eq!(answer.status, 200, "{path} {accept}");
        let coding = answer.head.field("content-encoding").unwrap_or_default();
        assert_eq!(coding, want, "{path} {accept}");
        assert!(open(coding, &answer.body) == plain(path), "{path} {accept}");
    }
    let refused = "Accept-Encoding: *;q=0\r\n";
    Answer::ask(&mut peer, "GET /rows/60", refused)?.check(406, b"");
    let sent = "Accept-Encoding: gzip\r\nContent-Length: 0\r\n";
    Answer::ask(&mut peer, "POST /sent", sent)?.check(200, b"");
    Answer::ask(&mut peer, "GET /sum/60", "")?.check(200, b"1770");
    Ok(())
}

fn ask(peer: &mut http2::Peer, id: u32, verb: u8, path: &str, accept: &str) -> io::Result<()> {
    use std::io::Write as _;
    if accept.is_empty() {
        return peer.get(id, path);
    }
    let fields = http2::Peer::field("accept-encoding", accept);
    let ask = http2::Peer::head(id, verb, path, &fields, verb == 2);
    peer.0.write_all(&ask)
}

fn answer(peer: &mut http2::Peer, id: u32) -> io::Result<(&'static str, Vec<u8>)> {
    let head = peer.take(1, 4, id)?;
    assert_eq!(http2::Peer::status(&head)?, 200);
    let has = |name: &str| {
        let line = [&[name.len() as u8], name.as_bytes()].concat();
        let known = [[0x5a].as_slice(), &line].concat();
        head.windows(known.len()).any(|part| part == known)
    };
    let coding = ["gzip", "br"].into_iter().find(|name| has(name));
    let mut body = Vec::new();
    loop {
        let part = peer.read()?;
        assert_eq!((part.kind, part.id), (0, id));
        body.extend(part.body);
        if part.bits == 1 {
            return Ok((coding.unwrap_or_default(), body));
        }
    }
}

#[test]
fn two() -> io::Result<()> {
    for (path, accept, want) in CASES {
        if path.ends_with("9000") {
            continue;
        }
        let mut peer = http2::Peer::dial(SITE.0)?;
        ask(&mut peer, 1, 2, path, accept)?;
        let (coding, body) = answer(&mut peer, 1)?;
        assert_eq!(coding, want, "{path} {accept}");
        assert!(open(coding, &body) == plain(path), "{path} {accept}");
    }
    let mut peer = http2::Peer::dial(SITE.0)?;
    ask(&mut peer, 1, 3, "/sent", "gzip")?;
    peer.send(0, 1, 1, &[b'x'; 90])?;
    let (coding, body) = answer(&mut peer, 1)?;
    assert_eq!(coding, "gzip");
    assert!(open(coding, &body) == plain("/text/90"));
    Ok(())
}
