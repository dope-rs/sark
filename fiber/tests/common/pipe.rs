use std::{fs, io, path};

/// a file that is full, and keeps a writer waiting until somebody reads
pub struct Pipe(pub path::PathBuf, fs::File);

impl Pipe {
    pub fn new(path: path::PathBuf) -> io::Result<Self> {
        use dope_sys::file::NONBLOCK;
        use std::{io::Write as _, os::unix::fs::OpenOptionsExt as _, process::Command};
        let made = Command::new("mkfifo").arg(&path).status()?;
        assert!(made.success(), "{made}");
        let mut how = fs::File::options();
        let how = how.read(true).write(true).custom_flags(NONBLOCK);
        let mut own = how.open(&path)?;
        loop {
            match own.write(&[0; 4096]) {
                Ok(_) => {}
                Err(cause) if cause.kind() == io::ErrorKind::WouldBlock => break,
                Err(cause) => return Err(cause),
            }
        }
        Ok(Self(path, own))
    }

    /// an empty one, `news` in the folder `home`, that keeps a reader waiting
    pub fn news(home: &path::Path) -> io::Result<fs::File> {
        let Self(_path, own) =
            Self::new(home.join("news")).and_then(|own| own.free().map(|()| own))?;
        Ok(own)
    }

    /// who waited goes on
    pub fn free(&self) -> io::Result<()> {
        use std::io::Read as _;
        loop {
            match (&self.1).read(&mut [0; 4096]) {
                Ok(_) => {}
                Err(cause) if cause.kind() == io::ErrorKind::WouldBlock => return Ok(()),
                Err(cause) => return Err(cause),
            }
        }
    }
}
