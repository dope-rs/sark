//! whatever is done to the folders of a site, a file at hand is what a fresh open would read

pub mod common;

use crate::common::desk;
use dope::timer;
use sark::files;
use std::{fs, os::fd, rc};

const ENDS: [&str; 3] = ["", ".gz", ".br"];

type Forms = [Option<Vec<u8>>; 3];

/// a file on its way, a step at a time
struct Load {
    path: String,
    due: Option<files::Due>,
    step: Step,
    forms: Forms,
}

enum Step {
    /// the folders in front of it, so many of them are done
    Home(usize),
    /// this one has its due and is not open yet
    Opens(usize),
    /// so many of its forms are read
    Reads(usize),
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Kind {
    Site,
    /// its root is a link to a release and laid anew now and then
    Release,
    /// more is written at once than the kernel remembers
    Flood,
}

struct World {
    dir: dope_test::Dir,
    dice: dope_test::Dice,
    kind: Kind,
    /// how many texts were written, and releases laid
    count: [u64; 2],
}

/// a path beneath the folder that stands open, if no link is on its way
fn at(root: &impl fd::AsFd, path: &str) -> Option<std::path::PathBuf> {
    use fd::AsRawFd as _;
    let mut full = std::path::PathBuf::from(format!("/proc/self/fd/{}", root.as_fd().as_raw_fd()));
    for name in path.split('/').filter(|name| !name.is_empty()) {
        full.push(name);
        if full.is_symlink() {
            return None;
        }
    }
    Some(full)
}

fn read(root: &impl fd::AsFd, path: &str, end: &str) -> Option<Vec<u8>> {
    fs::read(at(root, &format!("{path}{end}"))?).ok()
}

/// `a`, `a/b`: the folders in front of `a/b/x`, behind the first one
fn homes(path: &str) -> Vec<&str> {
    let ends = path.match_indices('/').map(|(at, _)| &path[..at]);
    [""].into_iter().chain(ends).collect()
}

fn asset(forms: &Forms) -> Option<rc::Rc<files::Asset>> {
    let [plain, gzip, brotli] = forms
        .each_ref()
        .map(|form| form.as_deref().map(desk::Desk::form));
    Some(files::Asset::new("x", 0, plain?, [gzip, brotli]).into())
}

/// what each kind of client gets
fn said(asset: &rc::Rc<files::Asset>) -> [Vec<u8>; 3] {
    ["", "gzip", "gzip, br"].map(|accept| {
        use sark::head::Head;
        let mut head = Head::NONE;
        head.accept = head.accept.with(accept.as_bytes());
        desk::Desk::asset(asset, &head).as_ref().to_vec()
    })
}

impl World {
    fn new(tag: &str, seed: u64, kind: Kind) -> Self {
        use std::fs::create_dir;
        let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), tag);
        create_dir(dir.join("spare")).expect("spare");
        let mut world = Self {
            dir,
            dice: dope_test::Dice(seed),
            kind,
            count: [0; 2],
        };
        if kind == Kind::Release {
            world.release();
        } else {
            create_dir(world.root()).expect("root");
        }
        world
    }

    fn root(&self) -> std::path::PathBuf {
        self.dir.join("root")
    }

    /// a name is a folder here and a file there, one is beside the other packed
    fn home(&mut self) -> std::path::PathBuf {
        let mut home = self.root();
        for _ in 0..self.dice.roll(4) {
            home.push(self.dice.pick(&["a", "b", "x"]));
        }
        home
    }

    fn file(&mut self) -> std::path::PathBuf {
        let name = self.dice.pick(&["x", "x", "y", "a"]);
        let end = self.dice.pick(&["", "", ".gz", ".br"]);
        self.home().join(format!("{name}{end}"))
    }

    fn text(&mut self) -> String {
        self.count[0] += 1;
        format!("text {}", self.count[0])
    }

    /// the next release stands beside the last one, then the link is laid
    fn release(&mut self) {
        use std::os::unix::fs::symlink;
        self.count[1] += 1;
        let next = format!("r{}", self.count[1]);
        for home in ["a/a", "a/b", "b/a", ""] {
            let home = self.dir.join(&next).join(home);
            fs::create_dir_all(&home).expect("release");
            fs::write(home.join("x"), format!("{next} {}", home.display())).expect("file");
        }
        let link = self.dir.join("link");
        symlink(&next, &link).expect("link");
        fs::rename(link, self.root()).expect("laid");
    }

    /// one change, and it may fail as the world is
    fn change(&mut self) {
        if self.kind == Kind::Release && self.dice.is_hit(2) {
            return self.release();
        }
        use std::fs::{remove_dir_all, remove_file};
        let root = self.root();
        let [one, two] = [(); 2].map(|()| self.home());
        let is_free = one != root && two != root;
        let _ = match self.dice.roll(14) {
            0..=2 => {
                let spare = self.dir.join("spare/n");
                fs::write(&spare, self.text()).and_then(|()| fs::rename(&spare, self.file()))
            }
            3 | 4 => fs::write(self.file(), self.text()),
            5 => remove_file(self.file()),
            6..=8 => fs::create_dir_all(one),
            9 | 10 if is_free => fs::rename(one, two),
            // one takes the place of the other
            11 if is_free => {
                let spare = self.dir.join("spare/d");
                let moves = [(&one, &spare), (&two, &one), (&spare, &two)];
                moves
                    .map(|(from, to)| fs::rename(from, to))
                    .into_iter()
                    .collect()
            }
            12 if is_free && self.dice.is_hit(30) => remove_dir_all(one),
            13 => fs::rename(self.file(), self.file()),
            _ => Ok(()),
        };
        let _ = remove_dir_all(self.dir.join("spare/d"));
    }
}

/// one step of a load, and the next one
fn step(shelf: &mut files::Shelf, load: &mut Load, now: timer::Tick) -> Option<Step> {
    let homes = homes(&load.path);
    match load.step {
        Step::Home(count) if count == homes.len() => {
            load.due = shelf.due(load.path.as_bytes());
            Some(Step::Reads(0))
        }
        Step::Home(count) if shelf.is_dir(homes[count].as_bytes()) => Some(Step::Home(count + 1)),
        Step::Home(count) => {
            load.due = shelf.due(homes[count].as_bytes());
            Some(Step::Opens(count))
        }
        Step::Opens(count) => {
            if let Some(due) = load.due.take() {
                use std::fs::File;
                let home = homes[count];
                let path = at(&*due.root, home).filter(|path| path.is_dir());
                if let Some(folder) = path.and_then(|path| File::open(path).ok()) {
                    let told = shelf.enter(&due, &folder.into());
                    told.expect("a file system of this machine");
                }
            }
            Some(Step::Home(count + 1))
        }
        Step::Reads(count) if count < ENDS.len() => {
            let root = match &load.due {
                Some(due) => due.root.clone(),
                None => shelf.root(now),
            };
            load.forms[count] = read(&*root, &load.path, ENDS[count]);
            Some(Step::Reads(count + 1))
        }
        Step::Reads(_) => {
            if let (Some(due), Some(asset)) = (&load.due, asset(&load.forms)) {
                shelf.keep(due, &asset);
            }
            None
        }
    }
}

fn run(seed: u64, kind: Kind) {
    let mut world = World::new("tree", seed, kind);
    let mut shelf = files::Shelf::open(&world.root(), files::Shelf::ROOM).expect("shelf");
    let mut loads = Vec::<Load>::new();
    let mut hits = 0;
    for pass in 0..2000 {
        // a second goes by with each pass, so its root is asked for each time
        use dope_test::Clock;
        let now = Clock::up(1000 * (pass + 1));
        for _ in 0..world.dice.roll(3) {
            world.change();
        }
        if kind == Kind::Flood && pass % 500 == 499 {
            for count in 0..9000 {
                let name = if count % 2 == 0 { "x" } else { "y" };
                let _ = fs::write(world.root().join(name), format!("flood {count}"));
            }
        }
        for _ in 0..3 {
            let full = world.file();
            let path = full.strip_prefix(world.root()).expect("below it");
            let path = path.to_str().expect("letters").to_owned();
            if let Some(found) = shelf.find(path.as_bytes(), now) {
                let root = shelf.root(now);
                let forms = ENDS.map(|end| read(&*root, &path, end));
                let fresh = asset(&forms).map(|asset| said(&asset));
                assert!(
                    fresh.as_ref() == Some(&said(&found)),
                    "seed {seed}, pass {pass}: {path} is not {forms:?}"
                );
                hits += 1;
            } else if loads.len() < 6 {
                loads.push(Load {
                    path,
                    due: None,
                    step: Step::Home(0),
                    forms: [None, None, None],
                });
            }
        }
        // now and then somebody leaves in the middle
        loads.retain(|_load| !world.dice.is_hit(3));
        loads.retain_mut(|load| {
            for _ in 0..=world.dice.roll(3) {
                if world.dice.is_hit(20) {
                    world.change();
                }
                match step(&mut shelf, load, now) {
                    Some(next) => load.step = next,
                    None => return false,
                }
            }
            true
        });
    }
    assert!(hits > 50, "{hits} hits");
}

#[test]
fn changes() {
    for seed in 1..=5 {
        run(seed, Kind::Site);
    }
}

#[test]
fn releases() {
    for seed in 6..=8 {
        run(seed, Kind::Release);
    }
}

#[test]
fn floods() {
    run(9, Kind::Flood);
}
