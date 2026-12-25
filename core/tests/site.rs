//! what falls when something is done to a served folder, and what stands

use dope_sys::file::watch;
use dope_test::alloc;
use sark::files;
use std::{fs, os::fd::AsFd as _, path};

#[global_allocator]
static MEMORY: alloc::Tracker = alloc::Tracker;

struct Own {
    dir: dope_test::Dir,
    root: path::PathBuf,
    site: files::Site,
    folders: Vec<files::Place>,
    now: u64,
}

impl Own {
    fn new(tag: &str) -> Self {
        let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), tag);
        fs::create_dir_all(dir.join("root/css/dark")).expect("folders");
        let mut own = Self::open(dir, "root");
        for name in ["", "css", "css/dark"] {
            own.enter(name);
        }
        own
    }

    fn open(dir: dope_test::Dir, root: &str) -> Self {
        let root = dir.join(root);
        let folder = fs::File::open(&root).expect("root");
        Self {
            site: files::Site::new(&root, folder.as_fd()).expect("site"),
            dir,
            root,
            folders: Vec::new(),
            now: 0,
        }
    }

    fn path(&self, name: &str) -> path::PathBuf {
        self.root.join(name)
    }

    /// all that was said is heard, in a pass of its own
    fn hear(&mut self) -> Option<fs::File> {
        use dope_test::Clock;
        self.now += 1;
        self.site.hear(Clock::up(self.now))
    }

    fn mark(&self, place: &files::Place, name: &str, kind: watch::Kind) {
        let file = fs::File::open(self.path(name)).expect("open");
        let told = place.mark(file.as_fd(), kind);
        told.expect("a file system of this machine");
    }

    fn enter(&mut self, name: &str) {
        let place = self.site.place(name.as_bytes()).expect("told of");
        self.mark(&place, name, watch::Kind::Dir);
        self.folders.push(place);
    }

    /// opened, with what lies packed beside it
    fn take(&self, name: &str) -> files::Place {
        let place = self.site.place(name.as_bytes()).expect("told of");
        for form in ["", ".gz", ".br"].map(|end| format!("{name}{end}")) {
            if self.path(&form).exists() {
                self.mark(&place, &form, watch::Kind::File);
            }
        }
        place
    }

    /// written, and opened when that has been heard
    fn write(&mut self, name: &str, text: &str) -> files::Place {
        fs::write(self.path(name), text).expect("write");
        self.hear();
        self.take(name)
    }

    fn is_on(&mut self, place: &files::Place) -> bool {
        self.hear();
        place.is_on()
    }

    /// so many marks the kernel keeps for this site
    fn marks(&self) -> usize {
        use std::{
            fs::{read_dir, read_to_string},
            os::unix::fs::MetadataExt as _,
        };
        let root = fs::metadata(&self.root).expect("root").ino();
        let root = format!(" ino:{root:x} ");
        let all = read_dir("/proc/self/fdinfo").expect("descriptors");
        let texts = all.filter_map(|file| read_to_string(file.ok()?.path()).ok());
        let mut own = texts.filter(|text| text.contains("inotify ") && text.contains(&root));
        own.next()
            .map_or(0, |text| text.matches("inotify wd:").count())
    }
}

#[test]
fn fresh() {
    let mut own = Own::new("fresh");
    let names = ["a", "b", "css/a", "css/b", "css/dark/a"];
    let [a, b, one, two, dark] = names.map(|name| own.write(name, name));
    own.hear();
    for place in [&a, &b, &one, &two, &dark] {
        assert!(place.is_on());
    }
    fs::write(own.path("next"), "x").expect("next");
    fs::rename(own.path("next"), own.path("a")).expect("rename");
    assert!(!own.is_on(&a) && b.is_on());
    fs::write(own.path("css/a"), "y").expect("in place");
    assert!(!own.is_on(&one) && two.is_on());
    fs::write(own.path("b.gz"), "z").expect("form");
    assert!(!own.is_on(&b));
    let b = own.take("b");
    fs::write(own.path("b.gz"), "y").expect("form");
    assert!(!own.is_on(&b));
    fs::remove_file(own.path("css/b")).expect("remove");
    assert!(!own.is_on(&two));
    fs::write(own.path("css/dark/b"), "x").expect("beside it");
    assert!(own.is_on(&dark));
}

/// what is said of a name while it is opened
#[test]
fn late() {
    let mut own = Own::new("late");
    fs::write(own.path("a"), "old").expect("old");
    let place = own.site.place(b"a").expect("told of");
    assert!(
        own.site.place(b"a") == Some(place.clone()),
        "one for all who ask"
    );
    fs::write(own.path("next"), "new").expect("next");
    fs::rename(own.path("next"), own.path("a")).expect("rename");
    assert!(!own.is_on(&place), "before it was open");
    let next = own.take("a");
    assert!(next != place, "another one from now on");
    own.mark(&place, "a", watch::Kind::File);
    drop(place);
    assert!(own.is_on(&next), "the last one takes nothing with it");
    fs::write(own.path("a"), "newer").expect("newer");
    assert!(!own.is_on(&next));
}

/// a file is told of by whatever name it is written to, one name outside or two in here
#[test]
fn other() {
    use std::fs::hard_link;
    let mut own = Own::new("other");
    let place = own.write("a", "one");
    assert!(own.is_on(&place));
    let away = own.dir.join("away");
    hard_link(own.path("a"), &away).expect("a name outside");
    assert!(!own.is_on(&place), "another name is news, too");
    for text in ["two", "three"] {
        let place = own.take("a");
        assert!(own.is_on(&place));
        fs::write(&away, text).expect("write");
        assert!(!own.is_on(&place), "{text}");
    }
    hard_link(&away, own.path("css/twin")).expect("a name in here");
    own.hear();
    let (one, two) = (own.take("a"), own.take("css/twin"));
    assert!(own.is_on(&one) && two.is_on());
    drop(own.take("css/twin"));
    fs::write(own.path("css/twin"), "four").expect("write");
    assert!(!own.is_on(&one) && !two.is_on());
    let (one, two) = (own.take("a"), own.take("css/twin"));
    drop(one);
    fs::write(&away, "five").expect("write");
    assert!(!own.is_on(&two), "it hangs there still");
}

/// whoever leaves leaves nothing behind, neither here nor in the kernel
#[test]
fn fled() {
    let mut own = Own::new("fled");
    let folders = own.marks();
    assert_eq!(folders, 3);
    fs::write(own.path("a.gz"), "packed").expect("form");
    let one = own.write("a", "one");
    let again = own.take("a");
    assert!(one == again);
    assert_eq!(own.marks(), folders + 2);
    drop(own.site.place(b"a"));
    use dope_test::alloc::Span;
    let span = Span::begin();
    for at in 0..100_000 {
        assert!(own.site.place(format!("css/{at}").as_bytes()).is_some());
    }
    let usage = span.finish();
    let held = usage.bytes - usage.released;
    assert!(held < 4096, "{held} {usage:?}");
    for _ in 0..1000 {
        own.write("css/b", "text");
    }
    assert_eq!(own.marks(), folders + 2);
    drop([one, again]);
    assert_eq!(own.marks(), folders);
}

/// a folder above is exchanged or closed, everything below is another one
#[test]
fn moved() {
    use std::{
        fs::{Permissions, set_permissions},
        os::unix::fs::PermissionsExt as _,
    };
    let mut own = Own::new("moved");
    let [dark, beside] = ["css/dark/a", "css.txt"].map(|name| own.write(name, "old"));
    let opens = own.site.place(b"css/dark/b").expect("told of");
    fs::rename(own.path("css"), own.path("gone")).expect("rename");
    fs::create_dir_all(own.path("css/dark")).expect("again");
    assert!(!own.is_on(&dark) && !opens.is_on() && beside.is_on());
    let none = own.site.place(b"css/dark/a");
    assert!(none.is_none(), "nobody tells of it");
    own.enter("css");
    own.enter("css/dark");
    let dark = own.write("css/dark/a", "new");
    assert!(own.is_on(&dark));
    let mode = Permissions::from_mode(0o700);
    set_permissions(own.path("css"), mode).expect("mode");
    assert!(!own.is_on(&dark) && beside.is_on());
    fs::write(own.path("css.gz"), "packed").expect("beside a folder");
    assert!(own.is_on(&beside));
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
    let mut own = Own::open(dir, "live");
    own.enter("");
    let place = own.take("a");
    assert!(own.is_on(&place));
    fs::remove_file(&own.root).expect("gone");
    assert!(own.hear().is_none() && place.is_on());
    let opens = own.site.place(b"b").expect("told of");
    symlink("two", &own.root).expect("laid anew");
    let folder = own.hear().expect("another folder");
    assert!(!place.is_on() && !opens.is_on());
    let [now, two] = [folder.metadata(), fs::metadata(own.dir.join("two"))].map(|facts| {
        use std::os::unix::fs::MetadataExt as _;
        facts.expect("facts").ino()
    });
    assert_eq!(now, two);
    assert!(own.hear().is_none(), "it is said once");
    own.enter("");
    let place = own.take("a");
    assert!(own.is_on(&place));
}

/// more was said than one pass reads: nothing stands until all of it is read
#[test]
fn loud() {
    let mut own = Own::new("loud");
    let place = own.write("css/a", "old");
    for at in 0..3000 {
        let name = own.path(["x", "y"][at % 2]);
        fs::write(&name, "loud").expect("write");
        fs::remove_file(name).expect("remove");
    }
    assert!(!own.is_on(&place));
    let is_told = |own: &Own| own.site.place(b"").is_some();
    assert!(!is_told(&own), "one pass has read all of it");
    let passes = (1..200).find(|_| {
        own.hear();
        is_told(&own)
    });
    assert!(passes.is_some(), "never read to its end");
    own.enter("");
    own.enter("css");
    let place = own.take("css/a");
    assert!(own.is_on(&place));
}
