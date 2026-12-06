use crate::{
    Cursor, session,
    wire::{Failure, InputError, parsing, recv::BODY_CAPACITY},
};
use dope::{
    core::driver::route::Identity,
    manifold::network::{listener::conn, wire},
};
use o3::buffer::bytes::window::Snapshot;
use o3::buffer::write::Sink as _;
use sark_core::life::sequence;
use sark_http::{
    field::scan,
    h1::{
        codec::canned,
        head::{self, line},
    },
};
use std::{num::NonZero, ops::ControlFlow, pin::Pin};

pub trait Request {
    fn has_input(&self) -> bool;
    fn has_work(&self) -> bool;
    fn pending_line(&mut self, source: Snapshot<BODY_CAPACITY>);
    fn clear(&mut self);

    fn begin<'out, 'a, 'w, 'd: 'a + 'w, ID, W, L, D>(
        &mut self,
        app: Pin<&mut D>,
        input: &mut Cursor<'_, '_>,
        turn: &mut session::Turn<'_, 'd, D, ID, W, L>,
        life: &mut L,
        native: session::Native<'out, 'a, 'w, 'd, D, ID, W, L>,
    ) -> session::Step<session::Native<'out, 'a, 'w, 'd, D, ID, W, L>>
    where
        ID: Identity,
        W: wire::Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
        D: session::Dispatch<'d, ID, W, L, Request = Self>,
        Self: Sized,
    {
        let reason = match line::Request::try_parse(&mut *input, D::METHODS) {
            Ok(ControlFlow::Continue(request)) => {
                return app.route(request, self, turn, life, native);
            }
            Ok(ControlFlow::Break(input)) => {
                let bytes = input.as_ref();
                if bytes.len() > head::MAX_BYTES {
                    parsing::Rejection::Close(canned::PAYLOAD_TOO_LARGE)
                } else if line::Request::try_partial(bytes).is_err() {
                    parsing::Rejection::Close(canned::BAD_REQUEST)
                } else {
                    let capacity = NonZero::new(bytes.len()).unwrap_or(NonZero::<usize>::MIN);
                    match Snapshot::<BODY_CAPACITY>::try_copy(bytes, capacity) {
                        Ok(source) => {
                            self.pending_line(source);
                            return ControlFlow::Break(turn.pause_head(self, input, native, life));
                        }
                        Err(cause) => {
                            parsing::Rejection::Failed(Failure::Input(InputError::Storage(cause)))
                        }
                    }
                }
            }
            Err(_) => parsing::Rejection::Close(canned::BAD_REQUEST),
        };
        ControlFlow::Break(turn.reject_line(self, input, reason, native, life))
    }
}

pub(super) fn fragment<'a, 'd>(
    prior: &[u8],
    input: &'a [u8],
) -> Result<&'a [u8], parsing::Rejection<'d>> {
    use crate::wire::parsing::Rejection;
    let end = if prior.last() == Some(&b'\r') {
        1
    } else {
        let bounded = &input[..input.len().min(head::MAX_BYTES.saturating_sub(prior.len()))];
        match scan::Match::find(b'\r', bounded) {
            Some(found) => found.start() + 2,
            None => input.len(),
        }
    };
    if prior.len().saturating_add(end) > head::MAX_BYTES {
        return Err(Rejection::Close(canned::PAYLOAD_TOO_LARGE));
    }
    Ok(&input[..end.min(input.len())])
}

pub(super) fn extend<'d>(
    source: &mut Snapshot<BODY_CAPACITY>,
    fragment: &[u8],
) -> Result<bool, parsing::Rejection<'d>> {
    use crate::wire::parsing::Rejection;
    source
        .write_slice(fragment)
        .map_err(|cause| Rejection::Failed(Failure::Input(InputError::Storage(cause))))?;
    match source.as_ref() {
        [.., b'\r', b'\n'] => Ok(true),
        [.., b'\r', _] => Err(Rejection::Close(canned::BAD_REQUEST)),
        _ => Ok(false),
    }
}
