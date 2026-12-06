use consume::Consume;
use o3::buffer::write::{Sink as _, consume};
use sark_http::h1::head::{Limit, ParseError, request};

use crate::{
    server::{ConnState, Error, Opening, Phase, Response, app::Sink},
    upgrade::request::Admission,
};

const MAX_BYTES: usize = 16 * 1024;

pub(super) fn drive(
    path: &str,
    state: &mut ConnState,
    out: &mut Response<'_>,
    user: &impl Sink,
) -> Result<(), consume::Error> {
    match admit(path, state.acc.as_ref()) {
        Ok(None) => {
            let error = Error::OpenTail {
                actual: state.acc.remaining(),
            };
            state.phase = reject(out, Response::REJECTION, error, user)?;
        }
        Err(error) => {
            state.phase = reject(out, Response::REJECTION, error, user)?;
        }
        Ok(Some((tail, accept, opening))) => {
            let head = state.acc.remaining() - tail.len();
            state.phase = upgrade(user, opening, out, &accept)?;
            state.acc.consume_max(head);
        }
    }
    Ok(())
}

pub(super) const fn too_large(actual: usize) -> Error {
    Error::Open(ParseError::too_large(actual, MAX_BYTES))
}

/// Admits the opening prefix before retaining bytes, independently of output capacity.
pub(super) fn check(state: &mut ConnState, chunk: &[u8]) -> Result<(), Error> {
    let buffered = state.acc.as_ref();
    // Every retained incomplete prefix was admitted by this check or the head parser.
    let remaining = MAX_BYTES - buffered.len();
    let bounded = &chunk[..chunk.len().min(remaining)];
    if sark_http::h1::head::through_end(buffered, bounded).is_some() {
        state.phase = Phase::Opening;
        return Ok(());
    }
    if chunk.len() > remaining {
        return Err(too_large(buffered.len() + chunk.len()));
    }
    Ok(())
}

type Admitted<'a> = (&'a [u8], [u8; 28], Opening<'a>);

pub(super) fn admit<'input>(
    path: &str,
    input: &'input [u8],
) -> Result<Option<Admitted<'input>>, Error> {
    let mut fields = Admission::<&'input [u8]>::default();
    let mut parser = request::scan::State::new(input, Limit::DEFAULT.with_bytes(MAX_BYTES));
    while let Some(field) = parser.read_borrowed().map_err(Error::Open)? {
        fields
            .field(field.name(), field.value(), field.value())
            .map_err(ParseError::Sink)
            .map_err(Error::Open)?;
    }
    let request::scan::Progress::Complete(head) = parser.finish() else {
        return Ok(None);
    };
    let (method, target) = head.line();
    let accept = fields
        .finish(
            method,
            target,
            head.version(),
            head.admission().body(),
            head.connection(),
            path.as_bytes(),
        )
        .map_err(Error::Handshake)?;
    let route = head.into_route();
    Ok(Some((
        route.body(),
        accept,
        Opening {
            authority: route.authority(),
            target: route.target(),
            origin: fields.origin(),
            cookie: fields.cookie(),
        },
    )))
}

/// Runs only after output reservation, so a deferred write cannot repeat admission.
pub(super) fn upgrade(
    user: &impl Sink,
    opening: Opening<'_>,
    out: &mut Response<'_>,
    accept: &[u8; 28],
) -> Result<Phase, consume::Error> {
    if let Err(error) = user.opening(opening) {
        return reject(out, Response::FORBIDDEN, error, user);
    }
    Response::upgrade_into(out.write.reborrow(), accept)?;
    Ok(Phase::Active)
}

fn reject(
    out: &mut Response<'_>,
    response: &[u8],
    cause: Error,
    user: &impl Sink,
) -> Result<Phase, consume::Error> {
    let result = out.write.write_slice(response);
    user.failed(cause);
    result?;
    Ok(Phase::Closed)
}
