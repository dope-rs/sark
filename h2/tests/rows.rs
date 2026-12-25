//! what an answer says once and names then, over the life of a table, read by a peer that keeps its own

pub mod common;

use dope_test::http2;
use std::{io, net, thread, time};

type Line = (Vec<u8>, Vec<u8>);

struct Site {
    peer: http2::Peer,
    table: common::table::Table,
    id: u32,
}

impl Site {
    /// a peer whose table has so many bytes
    fn new(most: usize) -> io::Result<Self> {
        Self::on(common::serve::<4>(), most)
    }

    fn on(address: net::SocketAddr, most: usize) -> io::Result<Self> {
        let mut peer = http2::Peer::dial(address)?;
        let wide = 0x4000_0000u32.to_be_bytes();
        let size = (most as u32).to_be_bytes();
        let rows = [&[0, 4], &wide[..], &[0, 1], &size[..]].concat();
        peer.send(4, 0, 0, &rows)?;
        peer.take(4, 1, 0)?;
        peer.send(8, 0, 0, &wide)?;
        let mut table = common::table::Table::default();
        table.most = most;
        Ok(Self { peer, table, id: 1 })
    }

    fn ask(&mut self, path: &str) -> io::Result<(Vec<Line>, usize, usize)> {
        self.want(path, b"")
    }

    /// what the head says and how many bytes it took, both but for its date, and how long the body is
    fn want(&mut self, path: &str, more: &[u8]) -> io::Result<(Vec<Line>, usize, usize)> {
        let id = self.id;
        self.id += 2;
        let start = [b"\x82\x86\x01\x01a\x04", &[path.len() as u8][..]].concat();
        let head = [&start, path.as_bytes(), more].concat();
        self.peer.send(1, 5, id, &head)?;
        let head = common::table::Table::frame(&mut self.peer)?;
        assert_eq!((head.kind, head.id), (1, id), "{path}: {head:?}");
        let mut lines = self.table.read(&head.body);
        let date = lines.iter().position(|line| line.0 == b"date");
        let date = date.unwrap_or_else(|| panic!("{path}: no date in {lines:?}"));
        let (_, date) = lines.remove(date);
        assert!(date.len() == 29 && date.ends_with(b" GMT"), "{path}");
        // a new one stands there by its letters, behind its name and its length
        let is_new = head.body.windows(29).any(|part| part == date);
        let took = head.body.len() - if is_new { 31 } else { 1 };
        let (mut is_last, mut size) = (head.bits & 1 != 0, 0);
        while !is_last {
            let frame = common::table::Table::frame(&mut self.peer)?;
            assert_eq!((frame.kind, frame.id), (0, id), "{path}: {frame:?}");
            (is_last, size) = (frame.bits & 1 != 0, size + frame.body.len());
        }
        Ok((lines, took, size))
    }

    /// what a stream says last, once it is over, and all its heads read
    fn over(&mut self, id: u32) -> io::Result<Vec<Line>> {
        let mut lines = Vec::new();
        loop {
            let frame = common::table::Table::frame(&mut self.peer)?;
            assert_eq!(frame.id, id, "{frame:?}");
            if frame.kind == 1 {
                lines = self.table.read(&frame.body);
            }
            if frame.kind == 3 || frame.bits & 1 != 0 {
                return Ok(lines);
            }
        }
    }
}

fn line(name: &str, value: impl ToString) -> Line {
    (name.into(), value.to_string().into())
}

/// all that is said of a file goes by rows from its second answer on: with its text, a part of it, or none
#[test]
fn files() -> io::Result<()> {
    const BROTLI: &[u8] = b"\x0f\x01\x02br";
    let mut site = Site::new(4096)?;
    site.ask("/ok")?;
    for size in [0, 3, 5000, 60_000] {
        let path = format!("/file?{size}");
        for (more, coding) in [(b"".as_slice(), None), (BROTLI, Some("br"))] {
            let (lines, _, body) = site.want(&path, more)?;
            assert_eq!(body, coding.map_or(size, |_| size / 2), "{path}");
            let tag = lines.iter().find(|line| line.0 == b"etag");
            let tag = tag.expect("a tag").clone();
            let facts = [
                tag.clone(),
                line("last-modified", "Tue, 14 Nov 2023 22:13:20 GMT"),
                line("accept-ranges", "bytes"),
            ];
            let kind = [line("content-type", "text/css; charset=utf-8")];
            let coding = coding.map(|name| line("content-encoding", name));
            let kind = kind.into_iter().chain(coding).collect::<Vec<_>>();
            let vary = [line("vary", "accept-encoding")];
            let said = |status: u16, size: usize| {
                let size = [line("content-length", size)];
                [&[line(":status", status)], &*kind, &vary, &size, &facts].concat()
            };
            assert_eq!(lines, said(200, body), "{path}");
            // a byte for each line
            let (again, bytes, _) = site.want(&path, more)?;
            assert_eq!((&again, bytes), (&lines, lines.len()), "{path}");
            let same = [more, b"\x0f\x1a\x12", &tag.1].concat();
            for _ in 0..2 {
                let (lines, bytes, body) = site.want(&path, &same)?;
                let same = [&[line(":status", 304)], &vary[..], &facts].concat();
                assert_eq!((lines, bytes, body), (same, 5, 0), "{path}");
            }
            if body > 2 {
                let part = [more, b"\x0f\x23\x09bytes=1-2"].concat();
                site.want(&path, &part)?;
                let (mut lines, bytes, size) = site.want(&path, &part)?;
                let span = lines.pop().expect("a range");
                assert_eq!(span, line("content-range", format!("bytes 1-2/{body}")));
                assert_eq!((&lines, size), (&said(206, 2), 2), "{path}");
                assert_eq!(bytes, lines.len() + 3 + span.1.len(), "{path}");
            }
        }
    }
    Ok(())
}

/// a length has a row from its second answer on if it finds a place, also one that only the body tells
#[test]
fn lengths() -> io::Result<()> {
    let mut site = Site::new(4096)?;
    let sizes: Vec<_> = (0..90).map(|at| (at * 37 + 1, "/fill?")).collect();
    let lists = (0..90).map(|at| (at + 2000, "/list?"));
    let asks: Vec<_> = sizes.into_iter().chain(lists).collect();
    let mut named = 0;
    for round in 0..3 {
        for (count, path) in &asks {
            let (lines, head, size) = site.ask(&format!("{path}{count}"))?;
            let kind = if *path == "/fill?" {
                "application/octet-stream"
            } else {
                "application/json"
            };
            let said = [
                line(":status", 200),
                line("content-type", kind),
                line("content-length", size),
            ];
            assert_eq!(lines, said);
            named += u32::from(round == 2 && head == 3);
        }
    }
    assert!((30..=36).contains(&named), "{named} of 36 places");
    // the kinds, the lengths, and a date for each second
    assert!(site.table.count() < 36 + 2 + 20, "{}", site.table.count());
    Ok(())
}

/// more kinds than stand beside a connection, each by its row when it comes again, in turns with the others
#[test]
fn kinds() -> io::Result<()> {
    let mut site = Site::new(4096)?;
    let paths = ["/ok", "/fill?2", "/list?0", "/bare?304", "/break?200"];
    for round in 0..200 {
        for path in paths {
            let (_, head, _) = site.ask(path)?;
            let least = if path == "/bare?304" { 1 } else { 3 };
            assert!(round == 0 || head == least, "{path}: {head}");
        }
    }
    Ok(())
}

/// a table that has no room for the next date is begun anew, and nothing that is named has fallen out of it
#[test]
fn seconds() -> io::Result<()> {
    use std::{collections::BTreeMap, time::Instant};
    let start = Instant::now();
    let mut sites = Vec::new();
    for most in [256, 300, 600, 1000] {
        sites.push(Site::new(most)?);
    }
    let mut heads = BTreeMap::new();
    while start.elapsed() < time::Duration::from_millis(5500) {
        for site in &mut sites {
            for path in ["/ok", "/text", "/ok", "/list?3", "/break?500", "/ok"] {
                let (lines, _, size) = site.ask(path)?;
                assert!(lines.contains(&line("content-length", size)), "{path}");
                let known = heads.entry(path).or_insert_with(|| lines.clone());
                assert_eq!(*known, lines);
            }
        }
        thread::sleep(time::Duration::from_millis(40));
    }
    Ok(())
}

/// the lines behind a body that go apart, for they are long, name no row and add none
#[test]
fn tolls() -> io::Result<()> {
    let mut site = Site::new(4096)?;
    let done = line("x-done", "yes");
    for count in [2000, 1, 2000, 1, 1, 2000] {
        let (id, path) = (site.id, format!("/toll?{count}"));
        site.id += 2;
        site.peer.get(id, &path)?;
        let lines = site.over(id)?;
        assert_eq!(lines.len(), count + 1);
        assert!(lines.contains(&done), "{path}");
        let (lines, _, size) = site.ask("/ok")?;
        assert_eq!(lines[2], line("content-length", size));
    }
    Ok(())
}

/// a page that goes on when its stream is given up answers nobody, and its head adds no row, whatever head comes next
#[test]
fn wills() -> io::Result<()> {
    let mut site = Site::new(4096)?;
    site.ask("/ok")?;
    for _ in 0..3 {
        use crate::common::ECHO;
        site.peer.get(site.id, "/will")?;
        site.peer.reset(site.id)?;
        thread::sleep(time::Duration::from_millis(40));
        let id = site.id + 2;
        site.id += 4;
        let expect = b"\x0f\x14\x0c100-continue".as_slice();
        site.peer.send(1, 4, id, &[ECHO, expect].concat())?;
        let go = site.table.read(&site.peer.take(1, 4, id)?);
        assert_eq!(go, [line(":status", 100)]);
        site.peer.send(0, 1, id, b"back")?;
        let lines = site.table.read(&site.peer.take(1, 4, id)?);
        assert!(lines.contains(&line("content-length", 4)), "{lines:?}");
        assert_eq!(site.peer.take(0, 1, id)?, b"back");
        for path in ["/list?3", "/ok", "/will"] {
            let (lines, _, size) = site.ask(path)?;
            assert_eq!(lines[2], line("content-length", size), "{path}");
        }
    }
    Ok(())
}

/// what was asked says the same when it is asked again, though others noted rows meanwhile that nobody was sent
fn same(asks: &[&str]) -> io::Result<()> {
    use crate::common::lends;
    for (address, path) in [
        (common::serve::<4>(), "/will"),
        (lends::<4>(65 << 10), "/spill"),
    ] {
        let mut site = Site::on(address, 4096)?;
        let mut known = Vec::new();
        for ask in asks {
            known.push((ask, site.ask(ask)?.0));
        }
        for (page, tail) in [("/flow", 0), ("/told", 1), ("/told", 1), ("/flow", 0)] {
            use std::io::Write as _;
            let (flow, gone) = (site.id, site.id + 2);
            site.id += 4;
            let head = http2::Peer::head(flow, 3, page, b"", false);
            site.peer.0.write_all(&head)?;
            site.table.read(&site.peer.take(1, 4, flow)?);
            site.peer.get(gone, path)?;
            if path == "/will" {
                site.peer.reset(gone)?;
                thread::sleep(time::Duration::from_millis(40));
            } else {
                site.over(gone)?;
            }
            site.peer.send(0, 1, flow, b"")?;
            assert_eq!(site.over(flow)?, vec![line("x-done", "yes"); tail]);
            for (ask, lines) in known.iter().rev() {
                assert_eq!(site.ask(ask)?.0, *lines, "{ask} behind {path}");
            }
        }
    }
    Ok(())
}

/// the end of an answer in pieces is no head, and counts no rows
#[test]
fn ends() -> io::Result<()> {
    same(&["/ok"])
}

/// where the table is deep a wrong count is silent: each name still finds a row, and says what another answer said
#[test]
fn silent() -> io::Result<()> {
    same(&["/list?1", "/fill?9000", "/ok"])
}

/// a head whose body broke off was never said: what it would have added has no row, whatever its error's page is
#[test]
fn broken() -> io::Result<()> {
    let mut site = Site::new(4096)?;
    let error = |status| {
        [
            line(":status", status),
            line("content-type", "text/plain; charset=utf-8"),
            line("content-length", 6),
        ]
    };
    for _ in 0..3 {
        site.ask("/ok")?;
        for status in [200, 500, 200] {
            assert_eq!(site.ask(&format!("/break?{status}"))?.0, error(status));
        }
        for path in ["/list?1", "/ok", "/fill?6"] {
            let (lines, _, size) = site.ask(path)?;
            assert_eq!(lines[2], line("content-length", size), "{path}");
        }
    }
    Ok(())
}
