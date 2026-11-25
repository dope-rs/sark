use o3::mem::Rejected;
use sark_core::{
    body::{
        self,
        admit::{self, Length, Plan, Retention},
    },
    decode::{exec, request, state},
    manifold::stream::Boundary,
};

#[derive(Debug, PartialEq, Eq)]
pub struct Prepared {
    pub len: usize,
}

pub enum Buffered {}

impl state::Set for Buffered {
    type SyncOpen<P: body::Policy> = usize;
    type SyncFinished<P: body::Policy> = usize;
    type TaskOpen = usize;
    type TaskFinished = usize;
    type DuplexOpen = usize;
    type DuplexFinished = usize;
    type UnsupportedOpen = usize;
    type UnsupportedFinished = usize;
}

impl state::admit::Bodies for Buffered {}
impl state::admit::End for Buffered {
    fn sync<P: body::Policy>(body: usize) -> usize { body }
}

impl<'d> request::Prepared<'d> for Prepared {
    type Execution = exec::Sync;
    type Family = state::Uniforms<Self>;
}

impl<'d> request::Head<'d> for Prepared {
    type Prepared = Self;
    type Start = request::Plain<state::Uniform<Self, state::Routed>>;

    fn try_start(
        self,
        limit: usize,
        boundary: Boundary,
    ) -> Result<Self::Start, Rejected<Self, body::Error>> {
        let body = Plan::new(Retention::Retained, self.len, Length::Known(self.len));
        match body.try_start(limit, boundary) {
            Ok(admit::Start::Open(body)) => Ok(request::Plain::new(state::Uniform::new(
                self,
                request::Body::Open(body),
            ))),
            Ok(admit::Start::Finished(body)) => Ok(request::Plain::new(state::Uniform::new(
                self,
                request::Body::Finished(body),
            ))),
            Err(error) => Err(Rejected::new(self, error)),
        }
    }
}

pub fn try_admit<'d>(
    prepared: Prepared,
) -> Result<state::Uniform<Prepared, state::Admitted>, Rejected<Prepared, body::Error>> {
    let routed = <Prepared as request::Head<'d>>::try_start(prepared, usize::MAX, Boundary::More)?;
    Ok(state::Admission::<'d, Prepared, state::Admitted>::admit(
        routed.into_state(),
    ))
}

pub struct Take;

impl<'d, P: request::Prepared<'d>> exec::Fold<'d, P, Buffered, exec::Sync> for Take {
    type Output = (usize, bool);

    fn open<S: state::Slot<'d, P, Kind = exec::Sync>>(self, slot: S, body: usize) -> Self::Output {
        drop(slot);
        (body, false)
    }

    fn finished<S: state::Slot<'d, P, Kind = exec::Sync>>(self, slot: S, body: usize) -> Self::Output {
        drop(slot);
        (body, true)
    }
}
