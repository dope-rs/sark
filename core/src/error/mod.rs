use crate::reply;
use o3::proof::range;
use std::{borrow, fmt, num};

pub(super) mod fixed;
pub(super) mod refusal;

#[derive(Clone, Copy, Debug)]
struct Wide(range::Fitted<num::NonZeroU64, range::Between<200, 599>>);

impl From<crate::Status> for Wide {
    fn from(status: crate::Status) -> Self {
        Self(status.0.fit())
    }
}

impl From<Wide> for crate::Status {
    fn from(wide: Wide) -> Self {
        Self(wide.0.fit())
    }
}

#[derive(Clone, Debug)]
struct Told {
    status: crate::Status,
    text: Option<borrow::Cow<'static, str>>,
    cause: Option<String>,
}

#[derive(Clone, Debug)]
enum Kind {
    Blank(Wide),
    Fixed(&'static crate::Fixed),
    Told(Box<Told>),
}

#[derive(Clone, Debug)]
pub struct Error(Kind);

const _: () = assert!(size_of::<Error>() == 16);

impl Error {
    pub const fn fixed(fixed: &'static crate::Fixed) -> Self {
        Self(Kind::Fixed(fixed))
    }

    #[cold]
    pub fn literal(status: crate::Status, text: &'static str) -> Self {
        Told {
            status,
            text: Some(text.into()),
            cause: None,
        }
        .into()
    }

    /// a text that is filled when the error happens
    #[cold]
    pub fn text(status: crate::Status, text: crate::Text<impl reply::Phrase>) -> Self {
        use crate::reply::Sheet;
        let mut sheet = Sheet::default();
        sheet.run(text.0.text());
        let bytes = Vec::from(sheet);
        Told {
            status,
            text: Some(String::from_utf8_lossy(&bytes).into_owned().into()),
            cause: None,
        }
        .into()
    }

    pub fn parts(&self) -> (crate::Status, Option<&str>) {
        match &self.0 {
            Kind::Blank(status) => ((*status).into(), None),
            Kind::Fixed(fixed) => (fixed.status, fixed.text),
            Kind::Told(told) => (told.status, told.text.as_deref()),
        }
    }

    #[cold]
    pub fn cause(self, cause: impl fmt::Display) -> Self {
        let mut told = Box::<Told>::from(self);
        told.cause = Some(cause.to_string());
        Self(Kind::Told(told))
    }
}

impl From<Told> for Error {
    fn from(told: Told) -> Self {
        Self(Kind::Told(told.into()))
    }
}

impl From<Error> for Box<Told> {
    fn from(error: Error) -> Self {
        let (status, text) = match error.0 {
            Kind::Blank(status) => (status.into(), None),
            Kind::Fixed(fixed) => (fixed.status, fixed.text),
            Kind::Told(told) => return told,
        };
        Self::new(Told {
            status,
            text: text.map(borrow::Cow::Borrowed),
            cause: None,
        })
    }
}

/// `{:#}` is the cause without its status
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (status, text) = self.parts();
        let cause = match &self.0 {
            Kind::Blank(_) | Kind::Fixed(_) => None,
            Kind::Told(told) => told.cause.as_deref(),
        };
        match cause.or(text) {
            Some(text) if f.alternate() => f.write_str(text),
            Some(text) => write!(f, "{status}: {text}"),
            None => status.fmt(f),
        }
    }
}

impl From<crate::Status> for Error {
    fn from(status: crate::Status) -> Self {
        Self(Kind::Blank(status.into()))
    }
}

impl From<crate::Refusal> for Error {
    fn from(refusal: crate::Refusal) -> Self {
        refusal.status().into()
    }
}

impl<E: std::error::Error + 'static> From<E> for Error {
    #[cold]
    fn from(error: E) -> Self {
        use std::fmt::Write as _;
        let mut status = crate::Status::INTERNAL_SERVER_ERROR;
        let mut text = error.to_string();
        let mut next: Option<&(dyn std::error::Error + 'static)> = Some(&error);
        while let Some(cause) = next {
            use dope::{Away, Unsure};
            if cause.is::<Away>() {
                status = crate::Status::SERVICE_UNAVAILABLE;
            } else if cause.is::<Unsure>() {
                status = crate::Status::BAD_GATEWAY;
            }
            next = cause.source();
            if let Some(cause) = next {
                let _ = write!(text, ": {cause}");
            }
        }
        Told {
            status,
            text: None,
            cause: Some(text),
        }
        .into()
    }
}

impl reply::Response for Error {
    const SAYS: bool = true;

    #[inline(always)]
    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        Self::say((self, out))
    }
}

impl Error {
    /// both in one: only who fails lays its way out into memory
    #[cold]
    fn say<C: reply::Carrier, H: reply::Headers>(
        (error, out): (Self, reply::Out<'_, C, H>),
    ) -> reply::Sent {
        use crate::Response as _;
        let told = match error.0 {
            Kind::Blank(status) => return out.status(status.into()).blank(),
            Kind::Fixed(fixed) => {
                let out = out.status(fixed.status);
                return match fixed.text {
                    Some(text) => text.send(out),
                    None => out.blank(),
                };
            }
            Kind::Told(told) => *told,
        };
        let status = told.status;
        let out = out.status(status);
        let sent = match told.text {
            Some(text) => text.send(out),
            None => out.blank(),
        };
        match told.cause {
            Some(cause) => sent.caused(status.cause(cause)),
            None => sent,
        }
    }
}
