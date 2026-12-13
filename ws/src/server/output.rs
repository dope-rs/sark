use o3::buffer::{
    storage::{self, NonEmpty, Shared},
    write::{self, consume::Consume as _},
};
use sark_core::manifold::duplex::Directive;

use crate::{
    fragment, frame, inbound,
    server::{ConnState, Error, Message, Phase, Response, Single, app::Sink},
};

pub(super) struct Output<'a> {
    pub(super) response: Response<'a>,
    pub(super) body: Option<NonEmpty<Shared>>,
    start: usize,
}

impl<'a> Output<'a> {
    pub(super) fn new(write: write::raw::Slice<'a, &'a mut usize>) -> Self {
        Self {
            start: write.len(),
            response: Response { write },
            body: None,
        }
    }

    pub(super) fn try_message<H: Sink>(
        &mut self,
        budget: H::Capacity,
        message: inbound::Message<'_, '_, inbound::ClientPeer>,
        user: &H,
    ) -> Result<Option<Phase>, Error> {
        let required = budget.into();
        if let Ok(write) = self
            .response
            .write
            .reborrow()
            .try_limit(required, frame::MAX_SERVER_CONTROL_WIRE)
        {
            return Self::dispatch(user, message.commit(), Single { write, budget }).map(Some);
        }
        if self.response.write.len() != self.start {
            return Ok(None);
        }
        let mut owner = storage::Owned::try_with(required).map_err(Error::Allocate)?;
        let mut write = write::raw::Slice::from(&mut owner);
        let mut stage = write.stage();
        let result = Self::dispatch(
            user,
            message.commit(),
            Single {
                write: stage.body(),
                budget,
            },
        );
        stage.commit();
        if let Ok(owner) = NonEmpty::try_new(owner) {
            self.body = Some(owner.into());
        }
        result.map(Some)
    }

    fn dispatch<H: Sink>(
        user: &H,
        message: fragment::Message<'_>,
        out: Single<'_, H::Capacity>,
    ) -> Result<Phase, Error> {
        let view = match &message {
            fragment::Message::WholeText(text) => Message::Text(text),
            fragment::Message::WholeBinary(data) => Message::Binary(data),
            fragment::Message::JoinedText(text) => Message::Text(text),
            fragment::Message::JoinedBinary(data) => Message::Binary(data),
        };
        Ok(if user.message(view, out.into())?.is_break() {
            Phase::Closed
        } else {
            Phase::Active
        })
    }

    pub(super) fn settle(&self, state: &mut ConnState) -> Directive {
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
