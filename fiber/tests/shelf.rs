//! what a served folder keeps at hand, seen by the files that it wants to be told of

use sark::files;
use sark_fiber::run;
use std::{collections, fs, io, net, os::unix::fs::MetadataExt as _, path};

pub mod common;

struct Inputs {
    door: net::SocketAddr,
    root: path::PathBuf,
}

#[derive(sark::Server)]
#[server(inputs = Inputs, policy = run::Public, h1 = inputs.door, workers = 1)]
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

struct World {
    root: path::PathBuf,
    peer: net::TcpStream,
}

impl World {
    #[track_caller]
    fn ask(&mut self, name: &str, status: u16, text: &str) {
        use dope_test::http::Answer;
        let answer = Answer::ask(&mut self.peer, &format!("GET /{name}"), "");
        answer.expect(name).check(status, text.as_bytes());
    }

    /// the numbers of the files and folders that the server is told of
    fn told(&self) -> io::Result<collections::BTreeSet<u64>> {
        let root = format!(" ino:{:x} ", fs::metadata(&self.root)?.ino());
        use std::fs::read_dir;
        for file in read_dir("/proc/self/fdinfo")? {
            use std::fs::read_to_string;
            let Ok(text) = read_to_string(file?.path()) else {
                continue;
            };
            if text.contains("inotify wd:") && text.contains(&root) {
                let marks = text.lines().filter_map(|line| {
                    let number = line.split(" ino:").nth(1)?.split(' ').next()?;
                    u64::from_str_radix(number, 16).ok()
                });
                return Ok(marks.collect());
            }
        }
        Ok(collections::BTreeSet::new())
    }

    fn number(&self, name: &str) -> u64 {
        fs::metadata(self.root.join(name)).expect(name).ino()
    }
}

/// a file is told of while it is at hand, and of what is not there nothing stays
fn held(world: &mut World) -> io::Result<()> {
    use std::fs::{create_dir_all, remove_file};
    create_dir_all(world.root.join("a/b"))?;
    for name in ["a/b/x", "a/b/x.br", "a/y"] {
        fs::write(world.root.join(name), "text")?;
    }
    world.ask("a/b/x", 200, "text");
    let all = ["", "a", "a/b", "a/b/x", "a/b/x.br"].map(|name| world.number(name));
    assert_eq!(world.told()?, all.into());
    for at in 0..200 {
        world.ask(&format!("a/b/none{at}"), 404, "");
        world.ask(&format!("none{at}/x"), 404, "");
    }
    assert_eq!(world.told()?, all.into());
    remove_file(world.root.join("a/b/x.br"))?;
    world.ask("a/b/x", 200, "text");
    assert_eq!(world.told()?, all[..4].iter().copied().collect());
    Ok(())
}

/// many are asked for once and few again and again: these stay, and all of them have an end
fn room(world: &mut World) -> io::Result<()> {
    let text = "x".repeat(4 << 10);
    let [often, once] = [("often", 100), ("once", 9000)].map(|(home, count)| {
        let names = (0..count).map(|at| format!("{home}/{at}"));
        names.collect::<Vec<_>>()
    });
    for home in ["often", "once"] {
        fs::create_dir(world.root.join(home))?;
    }
    for name in often.iter().chain(&once) {
        fs::write(world.root.join(name), &text)?;
    }
    for (at, name) in once.iter().enumerate() {
        world.ask(name, 200, &text);
        if at % 500 == 0 {
            for name in &often {
                world.ask(name, 200, &text);
            }
        }
    }
    let told = world.told()?;
    for name in &often {
        assert!(told.contains(&world.number(name)), "{name} has gone");
    }
    assert!(
        (5000..7000).contains(&told.len()),
        "{} are held",
        told.len()
    );
    Ok(())
}

#[test]
fn shelf() -> io::Result<()> {
    use crate::common::Door;
    use dope_test::Dir;
    let dir = Dir::new(env!("CARGO_TARGET_TMPDIR"), "shelf");
    let root = dir.join("site");
    fs::create_dir(&root)?;
    let own = root.clone();
    let door = Door::open(|door| Site::run(Inputs { door, root: own }));
    let peer = door.dial()?;
    let world = &mut World { root, peer };
    held(world)?;
    room(world)
}
