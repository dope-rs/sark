use crate::files;
use dope::file;
use std::io;

/// what the disk says of a file that stands open
#[derive(Clone, Copy, Debug)]
pub struct Facts {
    pub size: u64,
    /// in seconds since 1970
    pub changed: u64,
    nanos: u64,
    ino: u64,
}

impl Facts {
    /// a longer one is sent from the disk
    pub(super) const NEAR: u64 = 1 << 20;

    /// none, if it is no file
    pub fn of(file: &file::File) -> io::Result<Option<Self>> {
        use std::{os::unix::fs::MetadataExt as _, time::UNIX_EPOCH};
        let facts = file.facts()?;
        if !facts.is_file() {
            return Ok(None);
        }
        let time = facts.modified()?.duration_since(UNIX_EPOCH);
        let time = time.unwrap_or_default();
        Ok(Some(Self {
            size: facts.len(),
            changed: time.as_secs(),
            nanos: time.subsec_nanos().into(),
            ino: facts.ino(),
        }))
    }

    pub const fn is_near(&self) -> bool {
        self.size <= Self::NEAR
    }

    pub fn tag(&self) -> files::Tag {
        files::Tag::stamp([self.size, self.changed, self.nanos, self.ino])
    }
}
