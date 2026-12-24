use crate::run;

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
