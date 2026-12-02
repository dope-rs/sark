use dope::manifold::network::connection::egress;
use o3::buffer::{
    storage::{self, NonEmpty, Shared},
    write::{self, consume::Consume as _},
};

use crate::{
    fragment, inbound,
    server::{ConnState, Error, Message, Phase, Response, app::Sink},
};

pub(super) struct Output<'a> {
    pub(super) response: Response<'a>,
    pub(super) body: Option<NonEmpty<Shared>>,
}

impl<'a> Output<'a> {
    pub(super) fn new(buffer: write::raw::Slice<'a, &'a mut usize>) -> Self {
        Self {
            response: Response::new(buffer),
            body: None,
        }
    }

    pub(super) fn try_message<H: Sink>(
        &mut self,
        required: usize,
        message: inbound::Message<'_, '_, inbound::ClientPeer>,
        user: &H,
    ) -> Result<Option<Phase>, Error> {
        if required <= self.response.user {
            let room = self.response.user;
            let before = self.response.written;
            self.response.user = required;
            let result = Self::dispatch(user, message.commit(), &mut self.response);
            self.response.user = room - (self.response.written - before);
            return result.map(Some);
        }
        if self.response.written != 0 {
            return Ok(None);
        }
        let mut owner = storage::Owned::try_with(required).map_err(Error::Allocate)?;
        let mut response = Response::owned(&mut owner);
        let result = Self::dispatch(user, message.commit(), &mut response);
        if let Ok(owner) = NonEmpty::try_new(owner) {
            self.body = Some(owner.into());
        }
        result.map(Some)
    }

    fn dispatch<H: Sink>(
        user: &H,
        message: fragment::Message<'_>,
        out: &mut Response<'_>,
    ) -> Result<Phase, Error> {
        let view = match &message {
            fragment::Message::WholeText(text) => Message::Text(text),
            fragment::Message::WholeBinary(data) => Message::Binary(data),
            fragment::Message::JoinedText(text) => Message::Text(text),
            fragment::Message::JoinedBinary(data) => Message::Binary(data),
        };
        Ok(if user.message(view, out)?.is_break() {
            Phase::Closed
        } else {
            Phase::Active
        })
    }

    /// Completes the EOF transition before separating the output owners.
    pub(super) fn into_parts<P>(self, state: &mut ConnState<P>) -> Option<NonEmpty<Shared>> {
        if state.eof
            && !matches!(state.phase, Phase::Rejected(_))
            && (self.body.is_none() || (state.phase == Phase::Active && state.acc.is_empty()))
            && !state
                .inbound
                .required()
                .is_some_and(|need| need <= state.acc.remaining())
        {
            state.phase = Phase::Closed;
        }
        self.body
    }
}

mod raw {
    use super::*;

    impl Output<'_> {
        pub(in crate::server) fn finish<H: Sink>(self, state: &mut ConnState, user: &H) -> bool {
            if let Some(owner) = self.into_parts(state) {
                match egress::NonEmpty::try_new(owner.into_storage()) {
                    Ok(value) => {
                        // SAFETY: direct input requires empty pending; pump drained it first.
                        // Both private callers keep that field vacant through this output.
                        unsafe { std::ptr::write(&mut state.pending, Some((value, ()))) };
                    }
                    Err(rejected) => {
                        let (_, cause) = rejected.into_parts();
                        user.failed(Error::Egress(cause));
                        state.phase = Phase::Closed;
                        return false;
                    }
                }
            }
            true
        }
    }
}
