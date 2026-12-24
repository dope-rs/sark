use crate::files;

/// what is said of a file to whoever asks for it: its tag, and when it was changed in seconds since 1970
#[derive(Clone, Copy, Debug)]
pub struct Mark {
    pub tag: files::Tag,
    pub changed: u64,
}
