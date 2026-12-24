use crate::run;
use std::{fmt, path};

pub trait Signal {
    fn signal(&self, door: impl fmt::Display) -> Result<run::Ready, run::Error>;
}

impl Signal for str {
    fn signal(&self, door: impl fmt::Display) -> Result<run::Ready, run::Error> {
        Ok(run::Ready::Text(format!("{self} listening on {door}")))
    }
}

impl Signal for path::Path {
    fn signal(&self, _: impl fmt::Display) -> Result<run::Ready, run::Error> {
        use dope_runtime::Marker;
        let marker = Marker::new(self.to_owned()).map_err(run::Error::marker)?;
        Ok(run::Ready::File(Some(marker)))
    }
}

impl<P: AsRef<path::Path>> Signal for Option<P> {
    fn signal(&self, door: impl fmt::Display) -> Result<run::Ready, run::Error> {
        match self {
            Some(path) => path.as_ref().signal(door),
            None => Ok(run::Ready::File(None)),
        }
    }
}
