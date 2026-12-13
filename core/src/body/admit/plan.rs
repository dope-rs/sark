use crate::{
    body::{self, admit, flow},
    manifold::stream::Boundary,
};
use core::num::NonZero;

/// Route-selected payload policy before carrier bounds are applied.
pub enum Plan {
    Known {
        max: usize,
        length: usize,
        retention: admit::Retention,
    },
    Unknown {
        max: usize,
        retention: admit::Retention,
    },
}

impl Plan {
    pub const fn new(mode: admit::Retention, max: usize, length: admit::Length) -> Self {
        match length {
            admit::Length::Known(length) => Self::Known {
                max,
                length,
                retention: mode,
            },
            admit::Length::Unknown => Self::Unknown {
                max,
                retention: mode,
            },
        }
    }

    fn parts(&self) -> (Option<usize>, usize, admit::Retention) {
        match *self {
            Self::Known {
                max,
                length,
                retention: mode,
            } => (Some(length), max, mode),
            Self::Unknown {
                max,
                retention: mode,
            } => (None, max, mode),
        }
    }

    /// Admits unfinished input while retaining its exact open phase.
    pub fn try_open(&self, limit: usize) -> Result<admit::Track<admit::Open>, body::Error> {
        let (length, max, mode) = self.parts();
        try_open(length, max.min(limit), mode)
    }

    pub fn try_start(&self, limit: usize, boundary: Boundary) -> Result<admit::Start, body::Error> {
        let (length, max, mode) = self.parts();
        try_start(length, max, limit, boundary, mode)
    }

    pub fn try_framed<'d, C: flow::Buffer<'d>>(
        length: Option<usize>,
        max: usize,
        limit: usize,
        boundary: Boundary,
    ) -> Result<admit::Start, body::Error> {
        try_start(length, max, limit, boundary, C::INTAKE.retention())
    }

    /// Admits an already complete logical payload.
    pub fn try_admit(
        &self,
        limit: usize,
        len: usize,
    ) -> Result<admit::Track<admit::Finished>, body::Error> {
        self.try_open(limit)?.try_admit(len)
    }
}

fn try_start(
    length: Option<usize>,
    max: usize,
    limit: usize,
    boundary: Boundary,
    mode: admit::Retention,
) -> Result<admit::Start, body::Error> {
    if boundary == Boundary::More {
        return try_open(length, max.min(limit), mode).map(admit::Start::Open);
    }
    if let Some(declared) = length.and_then(NonZero::new) {
        admit::Bound::try_fixed(declared, max.min(limit))?;
        return Err(body::Error::LengthMismatch {
            actual: 0,
            declared: declared.get(),
        });
    }
    Ok(admit::Start::Finished(admit::Empty(())))
}

fn try_open(
    length: Option<usize>,
    limit: usize,
    mode: admit::Retention,
) -> Result<admit::Track<admit::Open>, body::Error> {
    let bound = match length {
        Some(actual) if actual > limit => return Err(body::Error::TooLarge { actual, limit }),
        Some(value) => admit::Bound { kind: true, value },
        None => admit::Bound {
            kind: false,
            value: limit,
        },
    };
    Ok(admit::Track::new(bound, mode))
}

const _: () = assert!(core::mem::size_of::<Plan>() == 3 * core::mem::size_of::<usize>());
