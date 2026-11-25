use sark_core::{
    body::{Policy, buffered, credit, receive::{raw::Receive, FinishError}},
    decode::{exec, request, state::{self, Slot, body as state_body, open}},
};
use o3::buffer::{resident, segments::Shape};

use crate::{manifold::requests::{self, entries::buffered::{Buffered, Finished, Receiving}, exchange}};

/// # Safety
/// The selected slot owns this body and its issuing account.
pub(super) unsafe fn try_finish<'d, P: request::Prepared<'d>, E: credit::Evidence, O: credit::Origin>(
    body: Buffered<'d, P>, ledger: &mut credit::raw::Ledger<'_, O>, evidence: E, _: O,
) -> Result<Finished<'d, P>, exchange::Error> {
    state::Flow::fold_open(body, Finish { ledger, evidence })
}

/// # Safety
/// The selected slot owns this body and its issuing account.
pub(super) unsafe fn try_push<'d, E: credit::Evidence, O: credit::Origin>(
    body: &mut impl state_body::Flow<Receiving<'d>>,
    ledger: &mut credit::raw::Ledger<'_, O>, evidence: E, input: Shape<resident::Shared<'d>>,
    request: credit::Limits, conn: credit::Limits,
) -> Result<(), requests::Error>
{
    state_body::Flow::inspect(body, Push { ledger, evidence, input, request, conn })
}

struct Push<'a, 'c, 'd, E, O: credit::Origin> {
    ledger: &'a mut credit::raw::Ledger<'c, O>,
    evidence: E,
    input: Shape<resident::Shared<'d>>,
    request: credit::Limits,
    conn: credit::Limits,
}

impl<'d, E: credit::Evidence, O: credit::Origin> Push<'_, '_, 'd, E, O> {
    fn receive<R: Receive<'d, Shape<resident::Shared<'d>>>>(self, body: &mut R) -> Result<(), requests::Error> {
        // SAFETY: try_push lends the selected slot under its issuing account.
        let pushed = unsafe { R::try_push(body, self.ledger, self.evidence, self.input, self.request, self.conn) };
        match pushed {
            buffered::Push::Accepted | buffered::Push::Discarded(_) => Ok(()),
            buffered::Push::Rejected { error, .. } => Err(requests::Error::Payload(error)),
        }
    }
}

impl<'d, E: credit::Evidence, O: credit::Origin> state_body::Inspect<Receiving<'d>> for Push<'_, '_, 'd, E, O> {
    type Output = Result<(), requests::Error>;
    fn apply<P: Policy>(self, value: state_body::Mut<'_, Receiving<'d>, P>) -> Self::Output {
        match value {
            state_body::Mut::SyncOpen(body) => self.receive(body),
            state_body::Mut::TaskOpen(body) => self.receive(body),
            state_body::Mut::SyncFinished(never)
            | state_body::Mut::TaskFinished(never)
            | state_body::Mut::DuplexOpen(never)
            | state_body::Mut::DuplexFinished(never)
            | state_body::Mut::UnsupportedOpen(never)
            | state_body::Mut::UnsupportedFinished(never) => match *never {},
        }
    }
}

/// # Safety
/// The selected slot owns this body and its issuing account.
pub(super) unsafe fn try_discard<'d, E: credit::Evidence, O: credit::Origin>(
    body: impl state_body::Flow<Receiving<'d>>,
    ledger: &mut credit::raw::Ledger<'_, O>, evidence: E, origin: O,
) -> Result<(), requests::Error> {
    let release = crate::manifold::requests::entries::buffered::release(body);
    // SAFETY: try_discard consumes this selected slot under its issuing account.
    let release = unsafe { credit::raw::Bind::bind(release, origin) };
    release.try_abandon(ledger, evidence).map_err(requests::Error::from)
}

struct Finish<'a, 'c, E, O: credit::Origin> {
    ledger: &'a mut credit::raw::Ledger<'c, O>,
    evidence: E,
}

fn failure(error: FinishError) -> exchange::Error {
    match error {
        FinishError::Body(body) => exchange::Error::Request(body.into()),
        FinishError::Release { body, release } => exchange::Error::Release { body, release },
    }
}

impl<'d, P: request::Prepared<'d>, E: credit::Evidence, O: credit::Origin> open::Fold<'d, P, Receiving<'d>> for Finish<'_, '_, E, O> {
    type Output = Result<Finished<'d, P>, exchange::Error>;

    fn sync<S: Slot<'d, P, Kind = exec::Sync>>(mut self, slot: S, body: <S::Body as Policy>::Receiving<'d, Shape<resident::Shared<'d>>>) -> Self::Output {
        // SAFETY: try_finish consumes this selected slot under its issuing account.
        let body = match unsafe { <<S::Body as Policy>::Receiving<'d, Shape<resident::Shared<'d>>> as Receive<'d, Shape<resident::Shared<'d>>>>::try_finish(body, self.ledger, &mut self.evidence) } {
            Ok(body) => body,
            Err(rejected) => {
                drop(slot);
                return Err(failure(<<S::Body as Policy>::Receiving<'d, Shape<resident::Shared<'d>>> as Receive<'d, Shape<resident::Shared<'d>>>>::reject(rejected, self.ledger, &mut self.evidence)));
            }
        };
        Ok(Finished::Sync(slot.finished::<state::Received<'d>>(body)))
    }

    fn task<S: state::TaskSlot<'d, P>>(mut self, slot: S, body: buffered::State<Shape<resident::Shared<'d>>>) -> Self::Output {
        // SAFETY: try_finish consumes this selected slot under its issuing account.
        let body = match unsafe { <_ as Receive<'d, Shape<resident::Shared<'d>>>>::try_finish(body, self.ledger, &mut self.evidence) } {
            Ok(body) => body,
            Err(rejected) => {
                drop(slot);
                return Err(failure(<buffered::State<Shape<resident::Shared<'d>>> as Receive<'d, Shape<resident::Shared<'d>>>>::reject(rejected, self.ledger, &mut self.evidence)));
            }
        };
        Ok(Finished::Task(slot.admit(body)))
    }
}
