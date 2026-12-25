use crate::run;
use dope_manifold::log;
use std::{marker, num};

/// whom a server tells that its doors are open
pub enum Ready {
    /// who looks for this file, made in that moment
    File(Option<dope_runtime::Marker>),
    /// who reads this line on stdout
    Text(String),
}

impl dope_runtime::Notify for Ready {
    type Error = run::Error;

    fn ready(self) -> Result<(), run::Error> {
        match self {
            Self::File(marker) => marker.ready().map_err(run::Error::marker),
            Self::Text(line) => {
                use std::io::{Write, stdout};
                writeln!(stdout(), "{line}")
                    .map_err(|cause| run::Error::new("cannot write to stdout", cause))
            }
        }
    }
}

/// a server whose doors are open: its log says where, and then whoever asked for it hears
pub(super) struct Stands<L> {
    doors: Vec<sark::Listener>,
    /// workers, and connections of each
    size: (usize, num::NonZeroU32),
    ready: Option<Ready>,
    log: marker::PhantomData<fn(L)>,
}

impl<L> Stands<L> {
    pub(super) fn new(
        doors: Vec<sark::Listener>,
        size: (usize, num::NonZeroU32),
        ready: Option<Ready>,
    ) -> Self {
        Self {
            doors,
            size,
            ready,
            log: marker::PhantomData,
        }
    }
}

impl<L: log::Log> dope_runtime::Notify for Stands<L> {
    type Error = run::Error;

    fn ready(self) -> Result<(), run::Error> {
        use std::fmt::from_fn;
        let doors = from_fn(|f| {
            for (at, door) in self.doors.iter().enumerate() {
                let gap = if at == 0 { "" } else { ", " };
                write!(f, "{gap}{door}")?;
            }
            Ok(())
        });
        match self.size {
            (1, rows) => L::info(format_args!(
                "listening on {doors} (1 worker, {rows} connections)"
            )),
            (count, rows) => L::info(format_args!(
                "listening on {doors} ({count} workers, {rows} connections each)"
            )),
        }
        self.ready.ready()
    }
}
