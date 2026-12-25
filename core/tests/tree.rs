//! whatever is done to the folders of a site, a file that stands is what a fresh open would read

use sark::files;
use std::{collections, fs, os::fd::AsFd as _, rc};

const ENDS: [&str; 3] = ["", ".gz", ".br"];

type Forms = [Option<Vec<u8>>; 3];

/// a file on its way, a step at a time
struct Load {
    path: String,
    /// where all of it is opened
    root: rc::Rc<fs::File>,
    /// the last folder of its way
    home: Option<files::Place>,
    place: Option<files::Place>,
    file: Option<fs::File>,
    step: Step,
    forms: Forms,
}

enum Step {
    /// the folders in front of it, so many of them are done
    Home(usize),
    /// this one has its place and is not open yet
    Enter(usize),
    /// each of its forms: opened, told of, read
    Open(usize),
    Mark(usize),
    Read(usize),
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Way {
    Site,
    /// its root is a link to a release and laid anew now and then
    Release,
    /// more is written at once than the kernel remembers
    Flood,
}

struct World {
    dir: dope_test::Dir,
    dice: dope_test::Dice,
    way: Way,
    /// how many texts were written, and releases laid
    count: [u64; 2],
}

/// a path beneath the folder that stands open, if no link is on its way
fn at(root: &fs::File, path: &str) -> Option<std::path::PathBuf> {
    use std::os::fd::AsRawFd as _;
    let mut full = std::path::PathBuf::from(format!("/proc/self/fd/{}", root.as_raw_fd()));
    for name in path.split('/').filter(|name| !name.is_empty()) {
        full.push(name);
        if full.is_symlink() {
            return None;
        }
    }
    Some(full)
}

fn open(root: &fs::File, path: &str) -> Option<fs::File> {
    let file = fs::File::open(at(root, path)?).ok()?;
    file.metadata().ok()?.is_file().then_some(file)
}

fn text(mut file: &fs::File) -> Option<Vec<u8>> {
    use std::io::Read as _;
    let mut text = Vec::new();
    file.read_to_end(&mut text).ok()?;
    Some(text)
}

/// `a`, `a/b`: the folders in front of `a/b/x`, behind the first one
fn homes(path: &str) -> Vec<&str> {
    let ends = path.match_indices('/').map(|(at, _)| &path[..at]);
    [""].into_iter().chain(ends).collect()
}

impl World {
    fn new(tag: &str, seed: u64, way: Way) -> Self {
        use std::fs::create_dir;
        let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), tag);
        for name in ["spare", "away"] {
            create_dir(dir.join(name)).expect("a folder outside");
        }
        let mut world = Self {
            dir,
            dice: dope_test::Dice(seed),
            way,
            count: [0; 2],
        };
        if way == Way::Release {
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

    /// a name outside of the site for some file in it
    fn away(&mut self) -> std::path::PathBuf {
        let name = self.dice.pick(&["1", "2", "3"]);
        self.dir.join("away").join(name)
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
        if self.way == Way::Release && self.dice.is_hit(2) {
            return self.release();
        }
        use std::fs::{hard_link, remove_dir_all};
        let root = self.root();
        let [one, two] = [(); 2].map(|()| self.home());
        let is_free = one != root && two != root;
        let _ = match self.dice.roll(18) {
            0..=2 => {
                let spare = self.dir.join("spare/n");
                fs::write(&spare, self.text()).and_then(|()| fs::rename(&spare, self.file()))
            }
            3 | 4 => fs::write(self.file(), self.text()),
            5 => fs::remove_file(self.file()),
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
            14 => {
                let away = self.away();
                let _ = fs::remove_file(&away);
                hard_link(self.file(), away)
            }
            15 | 16 => fs::write(self.away(), self.text()),
            17 => hard_link(self.file(), self.file()),
            _ => Ok(()),
        };
        let _ = remove_dir_all(self.dir.join("spare/d"));
    }
}

struct Shelf {
    site: files::Site,
    root: rc::Rc<fs::File>,
    kept: collections::BTreeMap<String, (files::Place, Forms)>,
}

impl Shelf {
    /// one step of a load, and the next one
    fn step(&mut self, load: &mut Load) -> Option<Step> {
        use dope_sys::file::watch::Kind;
        let homes = homes(&load.path);
        match load.step {
            Step::Home(count) if count == homes.len() => {
                load.place = self.site.place(load.path.as_bytes());
                Some(Step::Open(0))
            }
            Step::Home(count) => match self.site.folder(homes[count].as_bytes()) {
                Some(home) => {
                    load.home = Some(home);
                    Some(Step::Home(count + 1))
                }
                None => {
                    load.place = self.site.place(homes[count].as_bytes());
                    Some(Step::Enter(count))
                }
            },
            Step::Enter(count) => {
                let path = at(&load.root, homes[count]).filter(|path| path.is_dir());
                let folder = path.and_then(|path| fs::File::open(path).ok());
                if let (Some(place), Some(folder)) = (load.place.take(), folder) {
                    let told = place.mark(folder.as_fd(), Kind::Dir);
                    told.expect("a file system of this machine");
                    load.home = Some(place);
                }
                Some(Step::Home(count + 1))
            }
            Step::Open(count) if count < ENDS.len() => {
                load.file = open(&load.root, &format!("{}{}", load.path, ENDS[count]));
                Some(Step::Mark(count))
            }
            Step::Open(_) => {
                if let Some(place) = load.place.take()
                    && load.forms[0].is_some()
                    && place.is_on()
                {
                    let kept = (place, load.forms.clone());
                    self.kept.insert(load.path.clone(), kept);
                }
                None
            }
            Step::Mark(count) => {
                if let (Some(place), Some(file)) = (&load.place, &load.file) {
                    let told = place.mark(file.as_fd(), Kind::File);
                    told.expect("a file system of this machine");
                }
                Some(Step::Read(count))
            }
            Step::Read(count) => {
                load.forms[count] = load.file.take().and_then(|file| text(&file));
                Some(Step::Open(count + 1))
            }
        }
    }

    /// what stands after all that was said, against what lies there
    fn check(&mut self, world: &World) -> usize {
        self.kept.retain(|_path, (place, _)| place.is_on());
        let root = fs::File::open(world.root()).expect("root");
        for (path, (_, forms)) in &self.kept {
            let fresh = ENDS.map(|end| open(&root, &format!("{path}{end}")));
            let fresh = fresh.map(|file| file.and_then(|file| text(&file)));
            assert_eq!(&fresh, forms, "{path}");
        }
        self.kept.len()
    }
}

fn run(seed: u64, way: Way) {
    let mut world = World::new("world", seed, way);
    let root = fs::File::open(world.root()).expect("root");
    let mut shelf = Shelf {
        site: files::Site::new(&world.root(), root.as_fd()).expect("site"),
        root: root.into(),
        kept: collections::BTreeMap::new(),
    };
    let mut loads = Vec::<Load>::new();
    let mut hits = 0;
    for pass in 0..2000 {
        use dope_test::Clock;
        for _ in 0..world.dice.roll(3) {
            world.change();
        }
        if way == Way::Flood && pass % 500 == 499 {
            for count in 0..9000 {
                let name = if count % 2 == 0 { "x" } else { "y" };
                let name = world.root().join(name);
                let _ = fs::write(&name, "flood").and_then(|()| fs::remove_file(name));
            }
        }
        if let Some(root) = shelf.site.hear(Clock::up(pass)) {
            shelf.root = root.into();
        }
        hits += shelf.check(&world);
        while loads.len() < 6 {
            let full = world.file();
            let path = full.strip_prefix(world.root()).expect("below it");
            loads.push(Load {
                path: path.to_str().expect("letters").to_owned(),
                root: shelf.root.clone(),
                home: None,
                place: None,
                file: None,
                step: Step::Home(0),
                forms: [None, None, None],
            });
        }
        // now and then somebody leaves in the middle
        loads.retain(|_load| !world.dice.is_hit(3));
        loads.retain_mut(|load| {
            for _ in 0..=world.dice.roll(5) {
                if world.dice.is_hit(20) {
                    world.change();
                }
                match shelf.step(load) {
                    Some(next) => load.step = next,
                    None => return false,
                }
            }
            true
        });
    }
    assert!(hits > 100, "seed {seed}: {hits} hits");
}

#[test]
fn changes() {
    for seed in 1..=5 {
        run(seed, Way::Site);
    }
}

#[test]
fn releases() {
    for seed in 6..=8 {
        run(seed, Way::Release);
    }
}

#[test]
fn floods() {
    run(9, Way::Flood);
}
