use std::convert::Infallible;

use dope_fiber::reply::usage;
use protocol::response;
use crate::{capacity, conn, protocol};

pub(crate) enum Outcome<'d, E = Infallible> {
    Event(response::Event<'d>),
    Error(protocol::Error),
    Terminal(capacity::Error),
    Transport(conn::Error<E>),
}

impl<'d, E> Outcome<'d, E> {
    pub(crate) fn from_result(
        emission: Result<response::Event<'d>, protocol::Error>,
    ) -> Self {
        match emission {
            Ok(event) => Self::Event(event),
            Err(error) => Self::Error(error),
        }
    }
}

impl<E> usage::Footprint for Outcome<'_, E> {
    type Amount = usage::Usage;

    fn footprint(&self) -> usage::Usage {
        match self {
            Self::Event(event) => {
                let bytes = match event {
                    response::Event::Informational(head) | response::Event::Head(head) => {
                        head.headers().as_bytes().len()
                    }
                    response::Event::Data(data) => data.len(),
                    response::Event::Trailers(fields) => fields.as_bytes().len(),
                };
                usage::Usage::new(usage::Bytes::new(bytes), usage::Values::new(1))
            }
            Self::Error(_) => usage::Usage::new(usage::Bytes::ZERO, usage::Values::new(1)),
            Self::Terminal(_) | Self::Transport(_) => usage::Usage::ZERO,
        }
    }
}

impl<E> From<&capacity::Error> for Outcome<'_, E> {
    fn from(cause: &capacity::Error) -> Self {
        Self::Terminal(*cause)
    }
}

impl<E: conn::Detail> From<&conn::Error<E>> for Outcome<'_, E> {
    fn from(cause: &conn::Error<E>) -> Self {
        Self::Transport(match cause.try_clone() {
            Ok(error) => error,
            Err(error) => conn::Error::Retain(error),
        })
    }
}
