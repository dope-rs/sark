use crate::files::told::{names, place, root};
use dope::timer;
use std::{fs, io, os::fd, path, rc};

/// windows of words read in one pass; while more wait nothing stands
const MOST: u32 = 8;

/// the names that were opened below one folder, each until something is said of it
pub struct Site {
    root: root::Root,
    names: rc::Rc<names::Names>,
    seen: Option<timer::Tick>,
    /// words of the kernel still wait to be read
    is_late: bool,
    /// the name of which something was said last
    path: Vec<u8>,
}

impl Site {
    /// `folder` stands open, and `path` led there
    pub fn new(path: &path::Path, folder: fd::BorrowedFd<'_>) -> io::Result<Self> {
        Ok(Self {
            root: root::Root::new(path, folder)?,
            names: rc::Rc::default(),
            seen: None,
            is_late: false,
            path: Vec::new(),
        })
    }

    /// all that was said before this pass, once in it; a folder that has taken the place of the first one is given back
    #[inline(always)]
    #[must_use = "names are opened below this folder from now on"]
    pub fn hear(&mut self, now: timer::Tick) -> Option<fs::File> {
        if self.seen == Some(now) {
            return None;
        }
        self.seen = Some(now);
        self.look()
    }

    #[inline(never)]
    fn look(&mut self) -> Option<fs::File> {
        let root = self.root.next();
        if root.is_some() {
            self.names.fall(b"");
        }
        self.read();
        root
    }

    fn read(&mut self) {
        use std::mem::MaybeUninit;
        self.is_late = false;
        let Some(watch) = self.names.watch.get() else {
            return;
        };
        let mut room = [MaybeUninit::uninit(); 4096];
        for _ in 0..MOST {
            match watch.read(&mut room) {
                Ok(Some(changes)) => {
                    for change in changes {
                        self.names.take(change, &mut self.path);
                    }
                }
                Ok(None) => return,
                Err(_) => break,
            }
        }
        self.names.fall(b"");
        self.is_late = true;
    }

    /// a folder that stands and tells of its names; the first one is the empty path
    pub fn folder(&self, path: &[u8]) -> Option<place::Place> {
        self.names.find(path).filter(place::Place::is_told)
    }

    /// a name that is about to be opened, if the folder it lies in tells of it; one for all who ask until it falls
    pub fn place(&self, path: &[u8]) -> Option<place::Place> {
        use crate::files::Place;
        let home = match path.iter().rposition(|byte| *byte == b'/') {
            _ if self.is_late => return None,
            _ if path.is_empty() => None,
            at => Some(self.folder(&path[..at.unwrap_or(0)])?),
        };
        Some(Place::new(path, &self.names, home))
    }
}
