use crate::{
    files::{
        self,
        tree::{self, names},
    },
    reply,
};
use dope::{file, timer};
use dope_sys::file::watch;
use std::{io, path, rc};

/// windows of words read in one pass; while more wait nothing is kept
const MOST: u32 = 8;

/// the files that are at hand, each until something is said of a name on its way
pub struct Shelf {
    root: tree::root::Root,
    names: names::Names,
    seen: Option<timer::Tick>,
    /// words of the kernel still wait to be read
    is_late: bool,
    /// the name of which something was said last
    path: Vec<u8>,
}

impl Shelf {
    /// so many bytes of files are at hand, if there is memory for them
    pub const ROOM: usize = 32 << 20;

    /// with `room` bytes for its files
    pub fn open(root: &path::Path, room: usize) -> io::Result<Self> {
        Ok(Self {
            root: tree::root::Root::open(root)?,
            names: names::Names::new(room),
            seen: None,
            is_late: false,
            path: Vec::new(),
        })
    }

    /// where a name is opened that nobody tells of
    pub fn root(&mut self, now: timer::Tick) -> rc::Rc<file::File> {
        self.look(now);
        self.root.file.clone()
    }

    /// a file, after all that was said before this pass
    #[inline]
    pub fn find(&mut self, path: &[u8], now: timer::Tick) -> Option<rc::Rc<files::Asset>> {
        self.look(now);
        self.names.find(path)
    }

    #[inline(always)]
    fn look(&mut self, now: timer::Tick) {
        if self.seen != Some(now) {
            self.hear(now);
        }
    }

    #[inline(never)]
    fn hear(&mut self, now: timer::Tick) {
        use std::mem::MaybeUninit;
        if !self.names.gone.is_empty() {
            self.names.part(64);
        }
        if self.root.is_new(now) {
            self.names.clear();
        }
        self.seen = Some(now);
        self.is_late = false;
        let mut room = [MaybeUninit::uninit(); 4096];
        for _ in 0..MOST {
            let Some(watch) = &self.names.watch else {
                return;
            };
            match watch.read(&mut room) {
                Ok(Some(changes)) => changes.for_each(|change| self.take(change)),
                Ok(None) => return,
                Err(_) => break,
            }
        }
        self.names.clear();
        self.is_late = true;
    }

    /// one word of the kernel, perhaps of a folder that nobody asks for any more
    fn take(&mut self, change: watch::Change<'_>) {
        let (dir, name) = match change {
            watch::Change::Name(dir, name) => (dir, Some(name)),
            watch::Change::Gone(dir) => (dir, None),
            watch::Change::Lost => return self.names.clear(),
        };
        let Some(home) = self.names.home(dir) else {
            return;
        };
        self.path.clear();
        self.path.extend_from_slice(home);
        if let Some(name) = name {
            if !home.is_empty() {
                self.path.push(b'/');
            }
            self.path.extend_from_slice(name);
        }
        self.names.fall(&self.path);
        for end in files::Asset::ENDS {
            if let Some(base @ [_, ..]) = self.path.strip_suffix(end) {
                self.names.fall(base);
            }
        }
    }

    /// a folder whose names are told of; the first one is the empty path
    pub fn is_dir(&self, path: &[u8]) -> bool {
        self.names.is_dir(path)
    }

    /// a name that is about to be opened, if the kernel tells of its folder
    pub fn due(&self, path: &[u8]) -> Option<files::Due> {
        let is_told = !self.is_late && self.names.is_told(path);
        is_told.then(|| files::Due::new(path, &self.names.dues, &self.root.file))
    }

    /// this folder, opened for its due, tells of its names from now on
    pub fn enter(&mut self, due: &files::Due, folder: &file::File) -> Result<(), watch::Error> {
        if due.is_on() {
            let dir = self.told(folder)?;
            if self.names.home(dir).is_none() {
                self.names.fill(&due.name, names::Kept::Dir(dir));
            }
        }
        Ok(())
    }

    fn told(&mut self, folder: &file::File) -> Result<watch::Dir, watch::Error> {
        use std::os::fd::AsFd as _;
        let told = self.names.watch()?.dir(folder.as_fd());
        if !matches!(told, Err(watch::Error::Full(_))) {
            return told;
        }
        self.names.part(64);
        self.names.watch()?.dir(folder.as_fd())
    }

    /// room for a text of so many bytes; `None`: what is on its way to somebody leaves none
    pub fn room(&mut self, size: usize) -> Option<reply::Made> {
        self.names.room(size)
    }

    pub fn keep(&mut self, due: &files::Due, asset: &rc::Rc<files::Asset>) {
        if due.is_on() && !asset.is_short() {
            let kept = names::Kept::File(asset.clone());
            self.names.fill(&due.name, kept);
        }
    }
}
