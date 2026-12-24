use std::{fs, io, path};

/// a file that keeps a writer waiting until somebody reads
pub struct Pipe(pub path::PathBuf);

impl Pipe {
    pub fn new(path: path::PathBuf) -> io::Result<Self> {
        use std::process::Command;
        let made = Command::new("mkfifo").arg(&path).status()?;
        assert!(made.success(), "{made}");
        Ok(Self(path))
    }

    /// who waited goes on, as long as the file is kept
    pub fn free(&self) -> io::Result<fs::File> {
        use std::os::unix::fs::OpenOptionsExt as _;
        const NONBLOCK: i32 = 0o4000;
        fs::File::options()
            .read(true)
            .custom_flags(NONBLOCK)
            .open(&self.0)
    }
}
