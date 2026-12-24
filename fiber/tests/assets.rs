use dope_test::{http, http2};
use sark::files;
use sark_fiber::run;
use std::{fs, io, net, path};

#[derive(clap::Parser)]
#[command(ignore_errors = true)]
struct Args {
    #[arg(long)]
    door: Option<net::SocketAddr>,
    #[arg(long, default_value = "none")]
    left: path::PathBuf,
    #[arg(long, default_value = "none")]
    right: path::PathBuf,
}

#[derive(sark::Server)]
#[server(inputs = Args, policy = run::Public, h1 = inputs.door.expect("door"), workers = 1)]
struct Site {
    #[resource(from = inputs.left)]
    left: sark_fiber::Folder,
    #[resource(from = inputs.right, join = 2)]
    right: sark_fiber::Folder,
}

#[derive(sark::Headers)]
struct Keep {
    #[header("cache-control")]
    cache: &'static str,
}

#[sark::routes]
impl Site {
    #[get("/left/*name")]
    async fn left(&self, name: files::Name) -> sark::Result<sark_fiber::File> {
        self.left.open(&name).await
    }

    #[get("/right/*name")]
    async fn right(&self, name: files::Name) -> sark::Result<(Keep, sark_fiber::File)> {
        let cache = "max-age=60";
        Ok((Keep { cache }, self.right.open(&name).await?))
    }
}

fn small(root: &path::Path, child: &dope_test::Server) -> io::Result<()> {
    let peer = &mut child.dial()?;
    let css = http::Answer::ask(peer, "GET /left/css/a.css", "")?;
    css.check(200, b"body { margin: 0 }");
    let media = css.head.field("content-type");
    assert_eq!(media, Some("text/css; charset=utf-8"));
    assert_eq!(css.head.field("accept-ranges"), Some("bytes"));
    assert_eq!(css.head.field("cache-control"), None);
    let tag = css.head.field("etag").expect("tag");
    let date = css.head.field("last-modified").expect("date");
    for fields in [
        format!("If-None-Match: {tag}\r\n"),
        format!("If-None-Match: \"x\", W/{tag}\r\n"),
        format!("If-Modified-Since: {date}\r\n"),
        format!("A: b\r\nIf-None-Match: \"x\"\r\nC: d\r\nIf-None-Match: {tag}\r\nE: f\r\n"),
        format!("A: b\r\nIf-None-Match: {tag}\r\nC: d\r\nIf-None-Match: \"x\"\r\nE: f\r\n"),
    ] {
        let same = http::Answer::ask(peer, "GET /left/css/a.css", &fields)?;
        assert_eq!(same.status, 304, "{fields}");
        assert_eq!(same.head.field("etag"), Some(tag));
        assert_eq!(same.head.field("content-length"), None);
    }
    let gone = http::Answer::ask(peer, "GET /left/css/a.css", "If-Match: \"x\"\r\n")?;
    assert_eq!(gone.status, 412);
    let part = http::Answer::ask(peer, "GET /left/css/a.css", "Range: bytes=5-7\r\n")?;
    part.check(206, b"{ m");
    assert_eq!(part.head.field("content-range"), Some("bytes 5-7/18"));
    let part = http::Answer::ask(peer, "GET /left/css/a.css", "Range: bytes=18-\r\n")?;
    assert_eq!(part.status, 416);
    assert_eq!(part.head.field("content-range"), Some("bytes */18"));
    let bare = http::Answer::ask(peer, "HEAD /left/css/a.css", "")?;
    assert_eq!(bare.head.field("content-length"), Some("18"));
    for path in [
        "GET /left/none",
        "GET /left/css",
        "GET /left/../right/b.txt",
        "GET /left/%2e%2e/right/b.txt",
        "GET /left/.hidden",
    ] {
        assert_eq!(http::Answer::ask(peer, path, "")?.status, 404, "{path}");
    }
    let long = "n".repeat(253);
    fs::write(root.join("left").join(&long), "long")?;
    let known = "A: b\r\nIf-None-Match: *\r\n";
    let first = http::Answer::ask(peer, &format!("GET /left/{long}"), known)?;
    assert_eq!(first.status, 304);
    http::Answer::ask(peer, &format!("GET /left/{long}"), "")?.check(200, b"long");
    let other = http::Answer::ask(peer, "GET /right/b.txt", "")?;
    other.check(200, b"right");
    assert_eq!(other.head.field("cache-control"), Some("max-age=60"));
    fs::write(root.join("right/b.txt"), "changed")?;
    http::Answer::ask(peer, "GET /right/b.txt", "")?.check(200, b"changed");
    Ok(())
}

fn coded(child: &dope_test::Server) -> io::Result<()> {
    let peer = &mut child.dial()?;
    for (accept, body, coding) in [
        ("", "plain", None),
        ("Accept-Encoding: gzip\r\n", "gzip", Some("gzip")),
        ("Accept-Encoding: gzip, br\r\n", "br", Some("br")),
        ("Accept-Encoding: br;q=0\r\n", "plain", None),
    ] {
        let answer = http::Answer::ask(peer, "GET /left/c.js", accept)?;
        assert_eq!(answer.body, body.as_bytes(), "{accept}");
        assert_eq!(answer.head.field("content-encoding"), coding);
        assert_eq!(answer.head.field("vary"), Some("accept-encoding"));
        let tag = answer.head.field("etag").expect("tag");
        let fields = format!("{accept}If-None-Match: {tag}\r\n");
        let same = http::Answer::ask(peer, "GET /left/c.js", &fields)?;
        assert_eq!(same.status, 304);
        assert_eq!(same.head.field("vary"), Some("accept-encoding"));
    }
    Ok(())
}

fn framed(child: &dope_test::Server) -> io::Result<()> {
    let mut peer = http2::Peer::dial(child.addr)?;
    // it keeps no table, so each line comes in letters
    peer.send(4, 0, 0, &[0, 1, 0, 0, 0, 0])?;
    peer.take(4, 1, 0)?;
    let mut turns = (0..).map(stream);
    for (accept, body) in [
        ("", "plain"),
        ("gzip", "gzip"),
        ("gzip, br", "br"),
        ("br;q=0", "plain"),
    ] {
        use std::io::Write as _;
        let mut fields = match accept {
            "" => Vec::new(),
            _ => http2::Peer::field("accept-encoding", accept),
        };
        let id = turns.next().expect("stream");
        let ask = http2::Peer::head(id, 2, "/left/c.js", &fields, true);
        peer.0.write_all(&ask)?;
        let head = peer.take(1, 4, id)?;
        let coding = [&[15, 11, body.len() as u8], body.as_bytes()].concat();
        let is_coded = head.windows(coding.len()).any(|part| part == coding);
        assert_eq!(is_coded, body != "plain", "{accept}");
        assert_eq!(peer.take(0, 1, id)?, body.as_bytes());
        let tag = head.windows(2).position(|part| part == [15, 19]);
        let tag = &head[tag.expect("tag") + 2..];
        fields.extend([15, 26]);
        fields.extend(&tag[..1 + usize::from(tag[0])]);
        let id = turns.next().expect("stream");
        let ask = http2::Peer::head(id, 2, "/left/c.js", &fields, true);
        peer.0.write_all(&ask)?;
        assert_eq!(http2::Peer::status(&peer.take(1, 5, id)?)?, 304);
    }
    Ok(())
}

fn large(child: &dope_test::Server, text: &[u8]) -> io::Result<()> {
    let mut peers = [child.dial()?, child.dial()?, child.dial()?];
    let size = text.len();
    for peer in &mut peers {
        use std::io::Write as _;
        peer.write_all(b"GET /left/big HTTP/1.1\r\nHost: a\r\n\r\nGET /left/css/a.css HTTP/1.1\r\nHost: a\r\n\r\n")?;
    }
    for peer in &mut peers {
        let answer = http::Answer::read(peer, false)?;
        assert!(answer.status == 200 && answer.body == text);
        assert_eq!(http::Answer::read(peer, false)?.body.len(), 18);
    }
    let [peer, ..] = &mut peers;
    let bare = http::Answer::ask(peer, "HEAD /left/big", "")?;
    let count = size.to_string();
    assert_eq!(bare.head.field("content-length"), Some(count.as_str()));
    let part = http::Answer::ask(peer, "GET /left/big", "Range: bytes=70000-3000000\r\n")?;
    assert!(part.status == 206 && part.body == text[70_000..=3_000_000]);
    let last = http::Answer::ask(peer, "GET /left/big", "Range: bytes=-5\r\n")?;
    last.check(206, &text[size - 5..]);
    Ok(())
}

fn stream(at: usize) -> u32 {
    2 * at as u32 + 1
}

fn cold(root: &path::Path, child: &dope_test::Server) -> io::Result<()> {
    use std::io::Write as _;
    let body = |at: usize| vec![at as u8; at];
    for at in 0..400 {
        fs::write(root.join(format!("left/cold-{at}")), body(at))?;
    }
    let mut peers = Vec::new();
    for from in [0, 100, 200, 300] {
        peers.push((from, http2::Peer::dial(child.addr)?));
    }
    for (from, peer) in &mut peers {
        let asks = (0..100).flat_map(|at| {
            let path = format!("/left/cold-{}", *from + at);
            http2::Peer::head(stream(at), 2, &path, b"", true)
        });
        peer.0.write_all(&asks.collect::<Vec<_>>())?;
    }
    for (from, peer) in &mut peers {
        let mut left = 100;
        while left != 0 {
            let part = peer.read()?;
            let at = *from + (part.id as usize - 1) / 2;
            if part.kind == 1 {
                let bits = 4 | u8::from(at == 0);
                assert_eq!((http2::Peer::status(&part.body)?, part.bits), (200, bits));
                left -= usize::from(at == 0);
            } else {
                assert_eq!((part.kind, part.bits), (0, 1));
                assert!(part.body == body(at), "{at}");
                left -= 1;
            }
        }
    }
    Ok(())
}

/// a server that may have so many descriptors
fn tight(most: u32, args: &[&str]) -> io::Result<dope_test::Server> {
    use std::{env::current_exe, process::Command};
    let [addr] = dope_test::Server::free()?;
    let mut shell = Command::new("sh");
    shell
        .args(["-c", &format!("ulimit -n {most}; exec \"$0\" \"$@\"")])
        .arg(current_exe()?)
        .args(["--door", &addr.to_string()])
        .args(args);
    dope_test::Server::start(&mut shell, addr)
}

fn flood(root: &path::Path, args: &[&str]) -> io::Result<()> {
    use std::io::Write as _;
    fs::write(root.join("left/css/flood.js"), "flood")?;
    let child = tight(200, args)?;
    let asks = (0..100).flat_map(|at| {
        let path = "/left/css/flood.js";
        http2::Peer::head(stream(at), 2, path, b"", true)
    });
    let asks: Vec<u8> = asks.collect();
    let mut peers = Vec::new();
    for _ in 0..4 {
        peers.push(http2::Peer::dial(child.addr)?);
    }
    for peer in &mut peers {
        peer.0.write_all(&asks)?;
    }
    for peer in &mut peers {
        for _ in 0..100 {
            let part = peer.read()?;
            let front = (part.kind, part.bits, http2::Peer::status(&part.body)?);
            assert_eq!(front, (1, 4, 200));
            assert_eq!(peer.take(0, 1, part.id)?, b"flood");
        }
    }
    Ok(())
}

fn slow(mut peer: http2::Peer, text: &[u8]) -> io::Result<()> {
    for at in 0..8 {
        peer.get(stream(at), "/left/half")?;
    }
    let mut from = [0; 8];
    let (mut held, mut left) = (0, 8);
    while left != 0 {
        let part = peer.read()?;
        if part.kind == 1 {
            assert_eq!((http2::Peer::status(&part.body)?, part.bits), (200, 4));
            continue;
        }
        let from = &mut from[(part.id as usize - 1) / 2];
        assert_eq!(part.kind, 0);
        assert!(
            text[*from..].starts_with(&part.body),
            "{} at {from}",
            part.id
        );
        *from += part.body.len();
        if part.bits == 1 {
            assert_eq!(*from, text.len());
            left -= 1;
            continue;
        }
        let size = part.body.len() as u32;
        held += size;
        peer.send(8, 0, part.id, &size.to_be_bytes())?;
        if held > 30_000 {
            peer.send(8, 0, 0, &held.to_be_bytes())?;
            held = 0;
        }
    }
    Ok(())
}

fn many(child: &dope_test::Server, text: &[u8]) -> io::Result<()> {
    use std::thread::scope;
    let mut peers = Vec::new();
    for _ in 0..4 {
        peers.push(http2::Peer::dial(child.addr)?);
    }
    scope(|scope| {
        let peers = peers
            .into_iter()
            .map(|peer| scope.spawn(|| slow(peer, text)));
        let peers: Vec<_> = peers.collect();
        peers
            .into_iter()
            .try_for_each(|peer| peer.join().expect("a peer"))
    })
}

/// one descriptor is enough for all to whom a large file is sent at one time
fn crowd(root: &path::Path, args: &[&str]) -> io::Result<()> {
    use std::io::Write as _;
    fs::File::create(root.join("left/crowd"))?.set_len(2_000_000)?;
    let child = tight(60, args)?;
    let range = http2::Peer::field("range", "bytes=1999999-");
    let asks = (0..100).flat_map(|at| {
        let path = "/left/crowd";
        http2::Peer::head(stream(at), 2, path, &range, true)
    });
    let asks: Vec<u8> = asks.collect();
    let mut peers = Vec::new();
    for _ in 0..10 {
        peers.push(http2::Peer::dial(child.addr)?);
    }
    for peer in &mut peers {
        peer.0.write_all(&asks)?;
    }
    for peer in &mut peers {
        let (mut left, mut size) = (100, 0);
        while left != 0 {
            let part = peer.read()?;
            if part.kind == 1 {
                assert_eq!((http2::Peer::status(&part.body)?, part.bits), (206, 4));
            } else {
                size += part.body.len();
                left -= usize::from(part.bits & 1);
            }
        }
        assert_eq!(size, 100);
    }
    Ok(())
}

/// more files on the disk than the server may hold open, each of them is answered
fn gallery(root: &path::Path, args: &[&str]) -> io::Result<()> {
    use std::fs::{create_dir, read_dir, read_link};
    let home = root.join("left/large");
    create_dir(&home)?;
    for at in 0..1000 {
        fs::File::create(home.join(at.to_string()))?.set_len(1_100_000)?;
    }
    let child = tight(600, args)?;
    let peer = &mut child.dial()?;
    for at in (0..1000).chain(0..1000) {
        let ask = format!("GET /left/large/{at}");
        http::Answer::ask(peer, &ask, "Range: bytes=7-7\r\n")?.check(206, b"\0");
    }
    // nobody reads any of them now
    let files = read_dir(format!("/proc/{}/fd", child.id()))?;
    let files = files.filter_map(|file| read_link(file.ok()?.path()).ok());
    let held: Vec<_> = files.filter(|file| file.starts_with(&home)).collect();
    assert!(held.is_empty(), "{held:?}");
    Ok(())
}

fn main() -> io::Result<()> {
    use dope_test::Dir;
    use std::fs::create_dir_all;
    let args: Args = clap::Parser::parse();
    if args.door.is_some() {
        Site::run(args).expect("serve");
        return Ok(());
    }
    let root = Dir::new(env!("CARGO_TARGET_TMPDIR"), "assets");
    create_dir_all(root.join("left/css"))?;
    create_dir_all(root.join("right"))?;
    let text: Vec<u8> = (0..9_000_001_u32).map(|n| (n % 251) as u8).collect();
    let half = &text[..1_200_000];
    for (name, body) in [
        ("left/css/a.css", &b"body { margin: 0 }"[..]),
        ("left/.hidden", b"no"),
        ("left/big", &text),
        ("left/half", half),
        ("left/c.js", b"plain"),
        ("left/c.js.gz", b"gzip"),
        ("left/c.js.br", b"br"),
        ("right/b.txt", b"right"),
    ] {
        fs::write(root.join(name), body)?;
    }
    let [left, right] = ["left", "right"].map(|name| root.join(name).display().to_string());
    let args = ["--left", &left, "--right", &right];
    flood(&root, &args)?;
    crowd(&root, &args)?;
    let child = dope_test::Server::new(&args)?;
    small(&root, &child)?;
    coded(&child)?;
    framed(&child)?;
    large(&child, &text)?;
    cold(&root, &child)?;
    many(&child, half)?;
    gallery(&root, &args)?;
    println!("assets ok");
    Ok(())
}
