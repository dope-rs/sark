use dope::{file, timer};
use std::{fs, io, path, rc};

/// the first folder: none above it would tell of it, so its path is asked again
pub(super) struct Root {
    path: path::PathBuf,
    pub(super) file: rc::Rc<file::File>,
    id: [u64; 2],
    due: timer::Due,
}

impl Root {
    pub(super) fn open(path: &path::Path) -> io::Result<Self> {
        use std::fs::File;
        let file = File::open(path)?;
        let facts = file.metadata()?;
        if !facts.is_dir() {
            use std::io::ErrorKind;
            return Err(ErrorKind::NotADirectory.into());
        }
        Ok(Self {
            path: path.into(),
            file: rc::Rc::new(file.into()),
            id: id(&facts),
            due: timer::Due::PAST,
        })
    }

    /// whether another folder lies there now; a path that leads nowhere for the moment changes nothing
    pub(super) fn is_new(&mut self, now: timer::Tick) -> bool {
        use dope::timer::Span;
        use std::fs::metadata;
        if !self.due.is_past(now) {
            return false;
        }
        self.due = now.after(Span::ms(1000));
        if metadata(&self.path).is_ok_and(|facts| id(&facts) == self.id) {
            return false;
        }
        let Ok(root) = Self::open(&self.path) else {
            return false;
        };
        let due = self.due;
        *self = Self { due, ..root };
        true
    }
}

fn id(facts: &fs::Metadata) -> [u64; 2] {
    use std::os::unix::fs::MetadataExt as _;
    [facts.dev(), facts.ino()]
}
