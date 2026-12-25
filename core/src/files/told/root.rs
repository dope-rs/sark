use std::{fs, io, os::fd, path};

/// where the first folder lies; none above it would tell of it, so its path is asked again
pub(super) struct Root {
    path: path::PathBuf,
    id: [u64; 2],
}

impl Root {
    /// `folder` stands open, and the path led there
    pub(super) fn new(path: &path::Path, folder: fd::BorrowedFd<'_>) -> io::Result<Self> {
        let folder = fs::File::from(folder.try_clone_to_owned()?);
        Ok(Self {
            path: path.into(),
            id: id(&folder.metadata()?),
        })
    }

    /// another folder that lies there now; a path that leads nowhere for the moment changes nothing
    pub(super) fn next(&mut self) -> Option<fs::File> {
        use std::fs::metadata;
        let is_same = |facts: &fs::Metadata| id(facts) == self.id;
        if metadata(&self.path).is_ok_and(|facts| is_same(&facts)) {
            return None;
        }
        let folder = fs::File::open(&self.path).ok()?;
        let facts = folder.metadata().ok()?;
        if !facts.is_dir() || is_same(&facts) {
            return None;
        }
        self.id = id(&facts);
        Some(folder)
    }
}

fn id(facts: &fs::Metadata) -> [u64; 2] {
    use std::os::unix::fs::MetadataExt as _;
    [facts.dev(), facts.ino()]
}
