use dope_fiber::{ask, time};
use std::{error, fmt, rc};

#[derive(Clone, Debug)]
pub struct Error {
    pub miss: crate::Miss,
    pub attempts: u8,
    pub json: Option<sark::Error>,
    pub(crate) origin: Option<rc::Rc<crate::Origin>>,
    pub(crate) verb: Option<sark::Verb>,
    pub(crate) is_free: bool,
}

impl From<crate::Miss> for Error {
    fn from(miss: crate::Miss) -> Self {
        Self {
            miss,
            attempts: 1,
            json: None,
            origin: None,
            verb: None,
            is_free: false,
        }
    }
}

impl From<ask::Full> for Error {
    fn from(full: ask::Full) -> Self {
        crate::Miss::Unsent(crate::Fault::Full(full.0)).into()
    }
}

impl From<time::Elapsed> for Error {
    fn from(late: time::Elapsed) -> Self {
        let miss = if late.sent {
            crate::Miss::Open(crate::Fault::Late)
        } else {
            crate::Miss::Unsent(crate::Fault::Late)
        };
        miss.into()
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.verb {
            Some(verb) => write!(f, "HTTP {}", verb.as_str())?,
            None => f.write_str("HTTP request")?,
        }
        if let Some(origin) = &self.origin {
            write!(f, " to {origin}")?;
        }
        if let crate::Miss::Open(why @ crate::Fault::Status(_)) = self.miss {
            return write!(f, " failed, {why}");
        }
        let count = self.attempts;
        let plural = if count == 1 { "" } else { "s" };
        write!(f, " failed after {count} attempt{plural}, {}", self.miss)
    }
}

impl error::Error for Error {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        if !self.miss.is_away() {
            return None;
        }
        let is_open = match self.miss {
            crate::Miss::Open(crate::Fault::Status(status)) => {
                matches!(status.code().get(), 502 | 504)
            }
            crate::Miss::Open(_) => !self.is_free,
            crate::Miss::Unsent(_) => false,
        };
        Some(if is_open {
            use dope::Unsure;
            &Unsure
        } else {
            use dope::Away;
            &Away
        })
    }
}
