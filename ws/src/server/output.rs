use dope::manifold::network::{conn::egress, listener::conn::write::End};
use o3::buffer::{
    storage::{self, NonEmpty, Shared},
    write::{self, consume::Consume as _},
};
use sark_core::duplex::Directive;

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

    pub(super) fn stage(self, state: &mut ConnState, user: &impl Sink) -> End {
        if state.eof {
            self.settle(state);
        }
        let Some(owner) = self.body else {
            return if state.phase == Phase::Closed {
                End::Close
            } else {
                End::Open
            };
        };
        match egress::NonEmpty::try_new(owner.into_storage()) {
            Ok(value) => {
                state.pending = Some((value, ()));
                End::Open
            }
            Err(rejected) => {
                let (_, cause) = rejected.into_parts();
                user.failed(Error::Egress(cause));
                state.phase = Phase::Closed;
                End::Close
            }
        }
    }

    pub(super) fn settle<P>(&self, state: &mut ConnState<P>) -> Directive {
        let active = state.phase == Phase::Active;
        if active && self.body.is_some() && !state.acc.is_empty() {
            return Directive::Activate;
        }
        let end = state.eof
            && !matches!(state.phase, Phase::Rejected(_))
            && (active || self.body.is_none());
        let ready = (active || end)
            && state
                .inbound
                .required()
                .is_some_and(|need| need <= state.acc.remaining());
        if end && !ready {
            state.phase = Phase::Closed;
        }
        match state.phase {
            Phase::Closed => Directive::FinishSession,
            Phase::Active if ready => Directive::Activate,
            Phase::MessageTooBig | Phase::Rejected(_) => Directive::Activate,
            _ => Directive::Wait,
        }
    }
}
