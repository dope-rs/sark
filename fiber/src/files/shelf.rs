use crate::cache;
use dope::timer;
use dope_fiber::file;
use dope_sys::file::watch;
use sark::{files, reply};
use std::{io, os::fd::AsFd as _, path, rc};

/// so many bytes of files are at hand, if there is memory for them
pub(super) const ROOM: usize = 32 << 20;
/// a name with its place, here and in the kernel
const NOTE: usize = 1024;

/// a name that was opened, until something is said of it
pub(super) enum Held {
    Folder(files::Place),
    File(files::Place, rc::Rc<files::Asset>),
}

impl cache::Kept for Held {
    fn is_good(&self, _: timer::Tick) -> bool {
        let (Self::Folder(place) | Self::File(place, _)) = self;
        place.is_on()
    }

    fn is_out(&self) -> bool {
        matches!(self, Self::File(_, asset) if asset.is_out())
    }

    fn weight(&self) -> usize {
        match self {
            Self::Folder(_) => NOTE,
            Self::File(_, asset) => NOTE + asset.weight(),
        }
    }
}

/// what is at hand of a served folder, and where the rest of it is opened
pub(super) struct Shelf {
    pub(super) site: files::Site,
    pub(super) dir: file::Dir,
    rows: cache::Rows<Box<[u8]>, Held>,
}

impl Shelf {
    /// of `dir`, to which `root` led, with `room` bytes for its files
    pub(super) fn new(root: &path::Path, dir: file::Dir, room: usize) -> io::Result<Self> {
        Ok(Self {
            site: files::Site::new(root, dir.own.as_fd())?,
            dir,
            rows: cache::Rows::new(room),
        })
    }

    /// the names in the first folder are told of from now on
    pub(super) fn enter(&mut self) -> Result<(), watch::Error> {
        if let Some(place) = self.site.place(b"") {
            use dope_sys::file::watch::Kind;
            place.mark(self.dir.own.as_fd(), Kind::Dir)?;
            self.keep(b"", Held::Folder(place), timer::Tick::new(0));
        }
        Ok(())
    }

    /// all that was said before this pass; names are opened where the root leads now
    #[inline(always)]
    pub(super) fn hear(&mut self, now: timer::Tick) {
        if let Some(root) = self.site.hear(now) {
            self.dir.own = rc::Rc::new(root.into());
        }
    }

    #[inline]
    pub(super) fn find(&mut self, path: &[u8], now: timer::Tick) -> Option<rc::Rc<files::Asset>> {
        self.hear(now);
        match self.rows.find(self.rows.key(path), now)? {
            Held::File(_, asset) => Some(asset.clone()),
            Held::Folder(_) => None,
        }
    }

    pub(super) fn keep(&mut self, path: &[u8], held: Held, now: timer::Tick) {
        let key = self.rows.key(path.into());
        self.rows.keep(key, held, now);
    }

    pub(super) fn room(&mut self, size: usize) -> Option<reply::Made> {
        self.rows.room(size)
    }
}
