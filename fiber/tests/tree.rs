use sark::files;
use sark_fiber::run;
use std::{io, net, os::unix, path};

pub mod common;

struct Inputs {
    door: net::SocketAddr,
    root: path::PathBuf,
}

#[derive(sark::Server)]
#[server(inputs = Inputs, policy = run::Public, h1 = inputs.door, workers = 4)]
struct Site {
    #[resource(from = inputs.root)]
    root: sark_fiber::Folder,
}

#[sark::routes]
impl Site {
    #[get("/*name")]
    async fn file(&self, name: files::Name) -> sark::Result<sark_fiber::File> {
        self.root.open(&name).await
    }
}

/// a folder and in it `x` with this text
fn lay(home: &path::Path, text: &str) -> io::Result<()> {
    std::fs::create_dir_all(home)?;
    std::fs::write(home.join("x"), text)
}

/// a link that takes the place of whatever has the name, as `ln -sfn` and every deploy lays it
fn point(name: &path::Path, goal: &str) -> io::Result<()> {
    let next = name.with_file_name("..next");
    unix::fs::symlink(goal, &next)?;
    std::fs::rename(next, name)
}

struct Peer(net::TcpStream);

impl Peer {
    /// the text that stands there, or none
    #[track_caller]
    fn says(&mut self, path: &str, text: &str) {
        use dope_test::http::Answer;
        let ask = Answer::ask(&mut self.0, &format!("GET /{path}"), "");
        let status = if text.is_empty() { 404 } else { 200 };
        ask.expect(path).check(status, text.as_bytes());
    }
}

/// what is changed two folders up is new with the next question
fn above(peer: &mut Peer, site: &path::Path) -> io::Result<()> {
    for (home, text) in [("a/b", "one"), ("next/b", "two"), ("last/b", "three")] {
        lay(&site.join(home), text)?;
    }
    peer.says("a/b/x", "one");
    for (next, text) in [("next", "two"), ("last", "three")] {
        std::fs::rename(site.join("a"), site.join(format!("not-{next}")))?;
        peer.says("a/b/x", "");
        std::fs::rename(site.join(next), site.join("a"))?;
        peer.says("a/b/x", text);
    }
    peer.says("not-next/b/x", "one");
    Ok(())
}

/// a link is followed inside of the site, as a ConfigMap of Kubernetes is laid, and never out of it
fn link(peer: &mut Peer, site: &path::Path) -> io::Result<()> {
    let away = site.join("../../away");
    lay(&away, "secret")?;
    lay(&site.join("..one"), "one")?;
    lay(&site.join("..two"), "two")?;
    lay(&site.join("sub"), "sub")?;
    let [away, own] = [away.join("x"), site.join("sub/x")].map(|file| {
        let file = file.canonicalize().expect("a file");
        file.into_os_string().into_string().expect("text")
    });
    for (name, goal) in [
        ("..data", "..one"),
        ("x", "..data/x"),
        ("data", "..data"),
        ("sub/y", "../..data/x"),
        ("none", "nowhere"),
        ("loop", "loop"),
        ("out", "../../away/x"),
        ("home", "../../away"),
        ("sub/out", "../../../away/x"),
        ("root", &away),
        ("own", &own),
    ] {
        point(&site.join(name), goal)?;
    }
    let large = "large".repeat(300_000);
    std::fs::write(site.join("large"), &large)?;
    point(&site.join("sub/large"), "../large")?;
    peer.says("sub/large", &large);
    for text in ["one", "two"] {
        for path in ["x", "data/x", "sub/y"] {
            peer.says(path, text);
            peer.says(path, text);
        }
        for path in [
            "none", "loop", "out", "home/x", "sub/out", "root", "own", "data",
        ] {
            peer.says(path, "");
        }
        point(&site.join("..data"), "..two")?;
    }
    std::fs::remove_file(site.join("x"))?;
    peer.says("x", "");
    std::fs::write(site.join("x"), "plain")?;
    peer.says("x", "plain");
    Ok(())
}

/// a file has another name outside of the site, made after it was asked for, and is written to through that one
fn other(peer: &mut Peer, site: &path::Path) -> io::Result<()> {
    use std::fs::hard_link;
    lay(&site.join("both"), "one")?;
    peer.says("both/x", "one");
    let away = site.join("../../other");
    hard_link(site.join("both/x"), &away)?;
    peer.says("both/x", "one");
    for text in ["two", "three"] {
        std::fs::write(&away, text)?;
        peer.says("both/x", text);
        peer.says("both/x", text);
    }
    Ok(())
}

/// a folder that was asked for costs its server no descriptor
fn few(peer: &mut Peer, site: &path::Path) -> io::Result<()> {
    use std::fs::{read_dir, read_link};
    for at in 0..100 {
        lay(&site.join(format!("f{at}")), "text")?;
        peer.says(&format!("f{at}/x"), "text");
    }
    let home = site.canonicalize()?;
    let files = read_dir("/proc/self/fd")?.filter_map(|file| read_link(file.ok()?.path()).ok());
    let held = files.filter(|file| file.starts_with(&home) && *file != home);
    let held = held.collect::<Vec<_>>();
    assert!(held.is_empty(), "{held:?}");
    Ok(())
}

/// a deploy points the way to the site elsewhere, and no server has to be started again
fn anew(peer: &mut Peer, site: &path::Path) -> io::Result<()> {
    lay(&site.join("a"), "one")?;
    lay(&site.join("../2/a"), "two")?;
    peer.says("a/x", "one");
    for (goal, text) in [("2", "two"), ("1", "one")] {
        point(site, goal)?;
        peer.says("a/x", text);
    }
    std::fs::remove_file(site)?;
    peer.says("a/x", "one");
    Ok(())
}

/// a release and the file that its page alone names are there once its link is laid, whichever worker is asked
fn swap(door: &common::Door, site: &path::Path) -> io::Result<()> {
    let peers = (0..32).map(|_| door.dial().map(Peer));
    let mut peers = peers.collect::<io::Result<Vec<_>>>()?;
    for turn in 0..20 {
        let (page, own) = (format!("page {turn}"), format!("own{turn}"));
        let home = site.with_file_name(format!("release{turn}"));
        lay(&home, &page)?;
        std::fs::write(home.join(&own), "own")?;
        point(site, &format!("release{turn}"))?;
        for peer in &mut peers {
            peer.says("x", &page);
            peer.says(&own, "own");
        }
    }
    Ok(())
}

#[test]
fn tree() -> io::Result<()> {
    use dope_test::Dir;
    let dir = Dir::new(env!("CARGO_TARGET_TMPDIR"), "tree");
    let site = dir.join("sites/site");
    std::fs::create_dir_all(dir.join("sites/1"))?;
    unix::fs::symlink("1", &site)?;
    let root = site.clone();
    let door = common::Door::open(|door| Site::run(Inputs { door, root }));
    let peer = &mut Peer(door.dial()?);
    above(peer, &site)?;
    few(peer, &site)?;
    other(peer, &site)?;
    link(peer, &site)?;
    anew(peer, &site)?;
    swap(&door, &site)
}
