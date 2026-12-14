use core::ops::ControlFlow;

use crate::block::Initial;
use o3::mem::slot;

use crate::{
    conn,
    conn::{event, machine::ops::state, outputs},
    frame,
};

mod admit;
mod chain;
mod complete;
mod control;
mod frames;
mod fresh;
mod ingress;
mod settings;

pub use ingress::Ingress;

type Slot<'a, 'd, R, F, E> = slot::Vacant<'a, event::Event<'d, R, F, E>, (), slot::Tagged>;
type Progress<'a, 'd, R, F, E> = Result<ControlFlow<Slot<'a, 'd, R, F, E>>, conn::Error>;

struct Complete;

impl From<Complete> for frame::Block {
    fn from(_: Complete) -> Self {
        Self::End
    }
}

pub(in crate::conn::machine) fn prepare<R: Initial>(
    state: &mut state::State<R>,
    egress: &mut outputs::Egress<'_>,
    blocked: &mut bool,
) -> Result<(), conn::Error> {
    egress.outbound.tail().retry(&mut state.active_streams);
    egress.outbound.check().map_err(|cause| {
        *blocked = true;
        conn::Error::from(cause)
    })?;
    Ok(())
}

pub(in crate::conn::machine) fn finish<T>(
    egress: &mut outputs::Egress<'_>,
    blocked: &mut bool,
    result: Result<T, conn::Error>,
) -> Result<T, conn::Error> {
    let error = match result {
        Ok(value) => match egress.outbound.check() {
            Ok(()) => {
                *blocked = false;
                return Ok(value);
            }
            Err(cause) => conn::Error::from(cause),
        },
        Err(error) => error,
    };
    *blocked = error.is_pressure();
    Err(error)
}
