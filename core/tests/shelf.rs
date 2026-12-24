pub mod common;

use common::desk;
use dope_test::alloc;
use sark::files;
use std::{fs, path, rc};

#[global_allocator]
static MEMORY: alloc::Tracker = alloc::Tracker;

struct Site {
    dir: dope_test::Dir,
    root: path::PathBuf,
    shelf: files::Shelf,
    /// seconds, so that each asking looks where the first folder is
    now: u64,
}

impl Site {
    fn new(tag: &str) -> Self {
        let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), tag);
        fs::create_dir_all(dir.join("css/dark")).expect("folders");
        let mut site = Self::open(dir, "");
        for name in ["", "css", "css/dark"] {
            site.enter(name);
        }
        site
    }

    fn open(dir: dope_test::Dir, root: &str) -> Self {
        let root = dir.join(root);
        let shelf = files::Shelf::open(&root, files::Shelf::ROOM).expect("shelf");
        Self {
            dir,
            root,
            shelf,
            now: 1,
        }
    }

    fn path(&self, name: &str) -> path::PathBuf {
        self.root.join(name)
    }

    fn enter(&mut self, name: &str) {
        use std::fs::File;
        let due = self.shelf.due(name.as_bytes()).expect("told of");
        let folder = File::open(self.path(name)).expect("a folder");
        let told = self.shelf.enter(&due, &folder.into());
        told.expect("a file system of this machine");
        assert!(self.shelf.is_dir(name.as_bytes()), "{name}");
    }

    /// of a text that has its room there
    fn asset(&mut self, text: &str) -> rc::Rc<files::Asset> {
        let mut form = self.shelf.room(text.len()).expect("room");
        form.fill(text.as_bytes());
        files::Asset::new("a.txt", 0, form.into(), [None, None]).into()
    }

    fn load(&mut self, name: &str) {
        use std::fs::read_to_string;
        let due = self.shelf.due(name.as_bytes()).expect("told of");
        let text = read_to_string(self.path(name)).expect("read");
        let asset = self.asset(&text);
        self.shelf.keep(&due, &asset);
    }

    fn write(&mut self, name: &str, text: &str) {
        fs::write(self.path(name), text).expect("write");
        self.find(name);
        self.load(name);
    }

    fn find(&mut self, name: &str) -> Option<String> {
        use dope_test::Clock;
        use sark::head::Head;
        self.now += 1;
        let now = Clock::up(1000 * self.now);
        let found = self.shelf.find(name.as_bytes(), now)?;
        let sent = desk::Desk::asset(&found, &Head::NONE);
        let mut parts = sent.as_ref().splitn(6, |byte| *byte == b'|');
        assert_eq!(parts.next(), Some(b"200".as_slice()));
        let body = parts.nth(4).expect("body");
        Some(str::from_utf8(body).expect("text").to_owned())
    }
}

#[test]
fn fresh() {
    let mut site = Site::new("fresh");
    let names = ["a", "b", "css/a", "css/b", "css/dark/a"];
    for name in names {
        site.write(name, name);
    }
    for name in names {
        assert_eq!(site.find(name).as_deref(), Some(name));
    }
    fs::write(site.path("next"), "x").expect("next");
    fs::rename(site.path("next"), site.path("a")).expect("rename");
    assert_eq!(site.find("a"), None);
    assert_eq!(site.find("b").as_deref(), Some("b"));
    fs::write(site.path("css/a"), "y").expect("in place");
    assert_eq!(site.find("css/a"), None);
    assert_eq!(site.find("css/b").as_deref(), Some("css/b"));
    fs::write(site.path("b.gz"), "z").expect("form");
    assert_eq!(site.find("b"), None);
    fs::remove_file(site.path("css/b")).expect("remove");
    assert_eq!(site.find("css/b"), None);
    assert_eq!(site.find("css/dark/a").as_deref(), Some("css/dark/a"));
}

/// what is said of a name while it is loaded
#[test]
fn late() {
    let mut site = Site::new("late");
    fs::write(site.path("a"), "old").expect("old");
    let due = site.shelf.due(b"a").expect("told of");
    let again = site.shelf.due(b"a").expect("the same");
    assert!(due == again, "one load for all who ask");
    fs::write(site.path("a"), "new").expect("new");
    assert_eq!(site.find("a"), None);
    let old = site.asset("old");
    site.shelf.keep(&due, &old);
    assert_eq!(site.find("a"), None);
    site.load("a");
    assert_eq!(site.find("a").as_deref(), Some("new"));
}

/// whoever leaves while its file is opened leaves nothing behind
#[test]
fn fled() {
    let mut site = Site::new("fled");
    let one = site.shelf.due(b"a").expect("told of");
    drop(site.shelf.due(b"a"));
    let span = alloc::Span::begin();
    for at in 0..100_000 {
        let due = site.shelf.due(format!("css/{at}").as_bytes());
        assert!(due.is_some());
    }
    let usage = span.finish();
    let held = usage.bytes - usage.released;
    assert!(held < 4096, "{held} {usage:?}");
    let asset = site.asset("one");
    site.shelf.keep(&one, &asset);
    assert_eq!(site.find("a").as_deref(), Some("one"));
}

/// a folder above is exchanged, everything below is another one
#[test]
fn moved() {
    let mut site = Site::new("moved");
    site.write("css/dark/a", "old");
    site.write("css.txt", "beside");
    let due = site.shelf.due(b"css/dark/b").expect("told of");
    fs::rename(site.path("css"), site.path("gone")).expect("rename");
    fs::create_dir_all(site.path("css/dark")).expect("again");
    fs::write(site.path("css/dark/a"), "new").expect("new");
    assert_eq!(site.find("css/dark/a"), None);
    assert!(
        site.shelf.due(b"css/dark/a").is_none(),
        "nobody tells of it"
    );
    let old = site.asset("old");
    site.shelf.keep(&due, &old);
    assert_eq!(site.find("css/dark/b"), None);
    assert_eq!(site.find("css.txt").as_deref(), Some("beside"));
    site.enter("css");
    site.enter("css/dark");
    site.load("css/dark/a");
    assert_eq!(site.find("css/dark/a").as_deref(), Some("new"));
}

/// a packed file whose plain name is a folder
#[test]
fn beside() {
    let mut site = Site::new("beside");
    site.write("css/a", "old");
    fs::write(site.path("css.gz"), "packed").expect("packed");
    site.find("css/a");
    fs::write(site.path("css/a"), "new").expect("new");
    assert_eq!(site.find("css/a"), None);
}

/// its first folder is a link to a release, and for a moment to nothing
#[test]
fn release() {
    use std::os::unix::fs::symlink;
    let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "release");
    for name in ["one", "two"] {
        use std::fs::create_dir;
        create_dir(dir.join(name)).expect("release");
        fs::write(dir.join(name).join("a"), name).expect("file");
    }
    symlink("one", dir.join("live")).expect("link");
    let mut site = Site::open(dir, "live");
    site.enter("");
    site.load("a");
    assert_eq!(site.find("a").as_deref(), Some("one"));
    fs::remove_file(site.dir.join("live")).expect("gone");
    assert_eq!(site.find("a").as_deref(), Some("one"));
    let due = site.shelf.due(b"b").expect("told of");
    symlink("two", site.dir.join("live")).expect("laid anew");
    assert_eq!(site.find("a"), None);
    let old = site.asset("of the last release");
    site.shelf.keep(&due, &old);
    assert_eq!(site.find("b"), None);
    site.enter("");
    site.load("a");
    assert_eq!(site.find("a").as_deref(), Some("two"));
}

#[test]
fn bounded() {
    let mut site = Site::new("bounded");
    let text = "x".repeat(1 << 20);
    // what a turn is told has memory of its own
    desk::Desk::seen();
    let span = alloc::Span::begin();
    for at in 0..100 {
        site.write(&format!("f{at}"), &text);
        site.write("a", "often");
        assert_eq!(site.find("a").as_deref(), Some("often"));
        assert!(site.shelf.is_dir(b""), "a folder stays with what is in it");
    }
    let usage = span.finish();
    let held = usage.bytes - usage.released;
    assert!((28 << 20..34 << 20).contains(&held), "{held} {usage:?}");
}

/// files that are found again and again stay while many others are asked for once
#[test]
fn crowded() {
    let mut site = Site::new("crowded");
    let often = (0..200).map(|at| format!("css/{at}")).collect::<Vec<_>>();
    for name in &often {
        site.write(name, "often");
    }
    for at in 0..30_000 {
        let due = site.shelf.due(format!("css/dark/{at}").as_bytes());
        let once = site.asset("once");
        site.shelf.keep(&due.expect("told of"), &once);
        if at % 1000 == 0 {
            for name in &often {
                assert!(site.find(name).is_some(), "{name} at {at}");
            }
        }
    }
}

/// what is kept of small files takes the room that is said, with their heads and names
#[test]
fn small() {
    let mut site = Site::new("small");
    let span = alloc::Span::begin();
    for at in 0..40_000 {
        let name = format!("css/{at}");
        let due = site.shelf.due(name.as_bytes()).expect("told of");
        let small = site.asset("x");
        site.shelf.keep(&due, &small);
        if at % 8 == 0 {
            site.find("none");
        }
    }
    let usage = span.finish();
    let held = usage.bytes - usage.released;
    assert!(held < 40 << 20, "{held} {usage:?}");
}

/// more was written than one pass reads: nothing is kept until all of it is read
#[test]
fn loud() {
    let mut site = Site::new("loud");
    site.write("css/a", "old");
    for at in 0..6000 {
        fs::write(site.path(["x", "y"][at % 2]), "loud").expect("write");
    }
    fs::write(site.path("css/a"), "new").expect("new");
    assert_eq!(site.find("css/a"), None);
    let is_kept = |site: &mut Site| site.shelf.due(b"").is_some();
    assert!(!is_kept(&mut site), "one pass has read all of it");
    let passes = (1..200).find(|_| {
        site.find("css/a");
        is_kept(&mut site)
    });
    assert!(passes.is_some(), "never read to its end");
    site.enter("");
    site.enter("css");
    site.load("css/a");
    assert_eq!(site.find("css/a").as_deref(), Some("new"));
}
