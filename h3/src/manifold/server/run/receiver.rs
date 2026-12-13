use crate::{
    frame::ErrorCode,
    manifold::{
        requests::{self, Error},
        server::{lane::Plan, task::ingress::head},
    },
};
use o3::buffer::segments;
use sark_core::{
    body::{self, credit, flow},
    life::{self, Mode as _},
};
use std::convert::Infallible;

pub struct Receiver<'a, 'd, X: Plan<'d, ID>, O: credit::Origin, const ID: u8> {
    root: super::Input<'a, 'd, X, O, ID>,
    body: super::Incoming<'d, X, ID, O>,
}

impl<'a, 'd, X: Plan<'d, ID>, O: credit::Origin, const ID: u8> Receiver<'a, 'd, X, O, ID> {
    pub(super) fn take(
        live: super::Occupied<'a, 'd, X::App, X::Retention, ID, O>,
        body: super::Incoming<'d, X, ID, O>,
    ) -> Self {
        Self {
            root: super::Input { live },
            body,
        }
    }

    pub fn into_parts(
        self,
    ) -> (
        super::Input<'a, 'd, X, O, ID>,
        super::Incoming<'d, X, ID, O>,
    ) {
        (self.root, self.body)
    }

    pub(super) fn push_error(
        mut self,
        id: requests::Id,
        ledger: &mut credit::Ledger<'_, O>,
        native: &mut head::Head<'_, '_, 'd, X, ID>,
        code: ErrorCode,
    ) {
        let Some(resident) = native.reject_input(id, code) else {
            return self.root.restore(self.body);
        };
        let result = Self::abandon(self.body, id, ledger, native);
        self.root.live.remove();
        match result {
            Ok(()) => native.rejected(id, resident, code, life::Outcome::Rejected),
            Err(error) => native.close(Error::from(error).code()),
        }
    }

    fn abandon(
        input: super::Incoming<'d, X, ID, O>,
        id: requests::Id,
        ledger: &mut credit::Ledger<'_, O>,
        native: &mut head::Head<'_, '_, 'd, X, ID>,
    ) -> Result<(), credit::Error> {
        <X::App as super::Application<'d, ID>>::release::<O>(input)
            .try_abandon(ledger, native.evidence(id))
    }

    fn reject(
        root: super::Input<'a, 'd, X, O, ID>,
        id: requests::Id,
        code: ErrorCode,
        native: &mut head::Head<'_, '_, 'd, X, ID>,
    ) {
        if let Some(resident) = native.reject_input(id, code) {
            root.live.remove();
            native.rejected(id, resident, code, life::Outcome::Rejected);
        }
    }

    pub(super) fn step_error<E: flow::Failure>(
        mut self,
        id: requests::Id,
        ledger: &mut credit::Ledger<'_, O>,
        native: &mut head::Head<'_, '_, 'd, X, ID>,
        error: E,
    ) {
        let code = ErrorCode::CODES.reject(error.reject());
        let released = Self::abandon(self.body, id, ledger, native);
        self.root.live.idle();
        let code = match released {
            Ok(()) => {
                native.life.diagnostic(&error);
                drop(error);
                code
            }
            Err(release) => {
                native
                    .life
                    .diagnostic(&(error, body::Error::Credit(release)));
                ErrorCode::Internal
            }
        };
        Self::reject(self.root, id, code, native);
    }

    pub(super) fn end_error(
        mut self,
        ledger: &mut credit::Ledger<'_, O>,
        native: &mut head::Head<'_, '_, 'd, X, ID>,
        error: body::Error,
    ) {
        let id = self.root.id();
        let released = Self::abandon(self.body, id, ledger, native);
        self.root.live.idle();
        if let Err(release) = released {
            native.life.diagnostic(&error);
            native.life.diagnostic(&release);
            return native.close(ErrorCode::Internal);
        }
        Self::reject(self.root, id, ErrorCode::CODES.body(&error), native);
    }
}

pub(super) fn join<'d, X: Plan<'d, ID>, O: credit::Origin, C: flow::Codec<'d>, const ID: u8>(
    mut body: credit::Loan<&mut flow::Receiver<'d, C, (), Infallible>, O>,
    id: requests::Id,
    ledger: &mut credit::Ledger<'_, O>,
    native: &mut head::Head<'_, '_, 'd, X, ID>,
    source: Option<segments::raw::Data<'d, (), Infallible>>,
    buffers: &super::Buffers<'d>,
) -> Result<usize, ErrorCode> {
    use flow::PushError;
    use sark_core::life::exchange::Id;
    let mut event = native.life.body(Id::new(native.handle, id.stream_id()));
    match flow::Receiver::join(
        &mut body,
        ledger,
        &mut event,
        source,
        &native.h3.h3.ingress.segments,
        buffers.request,
        buffers.connection,
    ) {
        Ok(bytes) => Ok(bytes),
        Err(PushError::Body(error)) => Err(ErrorCode::CODES.body(&error)),
        Err(PushError::Codec(error)) => {
            Err(ErrorCode::CODES.reject(flow::Failure::reject(error.error())))
        }
    }
}
