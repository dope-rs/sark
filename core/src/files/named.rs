use crate::files;
use dope::file::path;

/// what a folder is asked for: a name that a route has judged, or a text that nobody has judged yet
pub trait Named {
    fn text(&self) -> &[u8];
    fn path(&self) -> Option<path::Relative<'_>>;
}

impl Named for files::Name {
    #[inline]
    fn text(&self) -> &[u8] {
        self.path().map_or(b"", |path| path.as_bytes())
    }

    fn path(&self) -> Option<path::Relative<'_>> {
        Self::path(self)
    }
}

impl Named for &files::Name {
    #[inline]
    fn text(&self) -> &[u8] {
        Named::text(*self)
    }

    fn path(&self) -> Option<path::Relative<'_>> {
        files::Name::path(self)
    }
}

impl<T: AsRef<[u8]>> Named for T {
    #[inline]
    fn text(&self) -> &[u8] {
        self.as_ref()
    }

    fn path(&self) -> Option<path::Relative<'_>> {
        path::Relative::parse(self.as_ref()).ok()
    }
}
