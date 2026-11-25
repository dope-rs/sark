use std::ptr;
use sark_core::duplex;
use super::Response;

use dope::{
    core::{
        BranchError,
        driver::{route::Identity, schedule::ready::task::owner},
    },
    manifold::network::listener::conn,
};
use sark_core::{
    body::{self, Policy, receive::raw::Receive},
    decode::{
        exec, request,
        state::{self as decode_state, Flow, Slot, open},
    },
    life,
    manifold::task::app::Runtime,
};
use sark_http::field::metadata::section::rules;
use o3::buffer::{resident, segments::Shape};

use crate::{
    server::{
        Target, payload,
        payload::Buffer,
        state,
        state::exchange::Data,
        task::{app::Drive, identify, ingress, response},
    },
    stream,
};

/// Completes the exact buffered request removed from this Drive's Book.
/// # Safety
/// `input` must have remained in `drive`'s Book throughout its charged lifetime.
pub(in crate::server::task) unsafe fn buffered<'a, 'd, ID, R, Q, F>(
    drive: Drive<'a, 'd, ID, R, Q>,
    connection: &'a mut crate::conn::machine::Connection<crate::ServerRole, F, o3::buffer::resident::Shared<'d>>,
    stream: stream::Key,
    input: ingress::Buffered<'d, R::Prepared>,
) where
    ID: Identity + 'd,
    R: Runtime<'d, Target = Target<'d, ID>>,
    Q: state::Transitions<conn::Id<'d, ID>>,
    F: rules::Policy,
{
    input.fold_open(Finish { drive, connection, stream });
}

/// Completes a selected synchronous request under its original Book account.
/// # Safety
/// `input` must have remained in `drive`'s Book throughout its charged lifetime.
pub(in crate::server::task) unsafe fn sync<'a, 'd, ID, R, Q, F, S>(
    drive: Drive<'a, 'd, ID, R, Q>,
    connection: &'a mut crate::conn::machine::Connection<crate::ServerRole, F, o3::buffer::resident::Shared<'d>>,
    stream: stream::Key,
    slot: S, body: <S::Body as Policy>::Receiving<'d, Data<'d>>,
) where
    ID: Identity + 'd,
    R: Runtime<'d, Target = Target<'d, ID>>,
    Q: state::Transitions<conn::Id<'d, ID>>,
    F: rules::Policy,
    S: Slot<'d, R::Prepared, Kind = exec::Sync>,
{
    (Finish { drive, connection, stream }).sync(slot, body);
}

/// Completes a selected task request under its original Book account.
/// # Safety
/// `input` must have remained in `drive`'s Book throughout its charged lifetime.
pub(in crate::server::task) unsafe fn start<'a, 'd, ID, R, Q, F>(
    drive: Drive<'a, 'd, ID, R, Q>,
    connection: &'a mut crate::conn::machine::Connection<crate::ServerRole, F, o3::buffer::resident::Shared<'d>>,
    stream: stream::Key,
    input: request::Admitted<exec::Task, R::Prepared, Buffer<'d>>,
) where
    ID: Identity + 'd,
    R: Runtime<'d, Target = Target<'d, ID>>,
    Q: state::Transitions<conn::Id<'d, ID>>,
    F: rules::Policy,
{
    (Finish { drive, connection, stream }).task(input);
}



struct Finish<'a, 'd, ID: Identity + 'd, R, Q, F>
where
    R: Runtime<'d, Target = Target<'d, ID>>,
    F: rules::Policy,
{
    drive: Drive<'a, 'd, ID, R, Q>,
    connection: &'a mut crate::conn::machine::Connection<crate::ServerRole, F, o3::buffer::resident::Shared<'d>>,
    stream: stream::Key,
}

impl<'d, ID: Identity + 'd, R, Q, F> open::Fold<'d, R::Prepared, ingress::Receiving<'d>>
    for Finish<'_, 'd, ID, R, Q, F>
where
    R: Runtime<'d, Target = Target<'d, ID>>,
    Q: state::Transitions<conn::Id<'d, ID>>,
    F: rules::Policy,
{
    type Output = ();

    fn sync<S: Slot<'d, R::Prepared, Kind = exec::Sync>>(self, slot: S, body: <S::Body as Policy>::Receiving<'d, Data<'d>>) -> Self::Output {
        self.sync(slot, body)
    }

    fn task<S: sark_core::decode::state::TaskSlot<'d, R::Prepared>>(self, slot: S, body: Buffer<'d>) -> Self::Output {
        let input = slot.admit::<exec::Task, _>(body);
        self.task(input)
    }
}

impl<'a, 'd, ID: Identity + 'd, R, Q, F> Finish<'a, 'd, ID, R, Q, F>
where
    R: Runtime<'d, Target = Target<'d, ID>>,
    Q: state::Transitions<conn::Id<'d, ID>>,
    F: rules::Policy,
{


    fn sync<S: Slot<'d, R::Prepared, Kind = exec::Sync>>(mut self, slot: S, body: <S::Body as Policy>::Receiving<'d, Data<'d>>) {
        let call = identify(self.drive.conn, self.stream);
        let result = self.drive.state.body_credit.scope(|mut ledger| {
            let mut evidence = self.drive.mode.body(call);
            // SAFETY: Finish retains this selected request under its original account.
            match unsafe { <<S::Body as Policy>::Receiving<'d, Data<'d>> as Receive<'d, Data<'d>>>::try_finish(body, &mut ledger, &mut evidence) } {
                Ok(body) => Ok((slot, body)),
                Err(rejected) => {
                    drop(slot);
                    Err(payload::finish_error(<<S::Body as Policy>::Receiving<'d, Data<'d>> as Receive<'d, Data<'d>>>::reject(rejected, &mut ledger, &mut evidence)))
                }
            }
        });
        match result {
            Ok((slot, body)) => {
                self.drive.mode.observe(life::Event::BuildReady(call));
                self.drive.queue(self.connection, self.stream, response::Response::Sync(slot.finished::<decode_state::Received<'d>>(body)));
            }
            Err(code) => self.drive.reset(self.connection, self.stream, code),
        }
    }

    fn task(mut self, input: request::Admitted<exec::Task, R::Prepared, Buffer<'d>>) {
        let Some(input) = self.complete(input) else {
            return;
        };
        let result = match self
            .drive
            .tasks
            .vacant(self.drive.index, self.drive.conn, self.stream)
        {
            Ok(vacant) => {
                let (target, vacant) = vacant.target();
                match Runtime::try_dispatch(
                    self.drive.router.as_mut(), input, target,
                    owner::Owner::from(self.drive.conn), self.drive.parent,
                ) {
                    Ok(value) => { vacant.insert(value); Ok(()) }
                    Err(error) => Err(BranchError::Second(error)),
                }
            },
            Err(error) => Err(BranchError::First(error)),
        };
        if let Err(cause) = result {
            let code = match &cause {
                BranchError::First(error) => error.code(),
                BranchError::Second(error) => ingress::errors::reject_code(R::rejection(error)),
            };
            self.drive.reset(self.connection, self.stream, code);
            return;
        }
        let call = identify(self.drive.conn, self.stream);
        self.drive.mode.observe(life::Event::TaskAdmitted(call));
    }

    fn complete<K>(
        &mut self,
        input: request::Admitted<K, R::Prepared, Buffer<'d>>,
    ) -> Option<request::Admitted<K, R::Prepared, body::Body<Shape<resident::Shared<'d>>>>> {
        let call = identify(self.drive.conn, self.stream);
        let result = self.drive.state.body_credit.scope(|mut ledger| {
            input
                .try_map_body(|body| {
                    // SAFETY: Finish retains this selected or newly admitted body
                    // in the exact Book that owns this account until settlement.
                    let body = unsafe { ledger.bind(body) };
                    body.try_finish(&mut ledger, self.drive.mode.body(call))
                })
                .map_err(|failure| {
                    payload::release_rejected(failure, &mut ledger, &mut self.drive.mode.body(call))
                })
        });
        match result {
            Ok(input) => {
                self.drive.mode.observe(life::Event::BuildReady(call));
                Some(input)
            }
            Err(code) => {
                self.drive.reset(self.connection, self.stream, code);
                None
            }
        }
    }
}

pub(super) const BODY: u8 = 6;

/// The matched Head is still resident and every borrow of its fields has ended.
pub(in crate::server::task) unsafe fn body<'d, P, D, X>(value: ptr::NonNull<Response<'d, P, D, X>>)
where
    P: request::Prepared<'d>,
    D: duplex::Session<'d>,
{
    unsafe { value.as_ptr().cast::<u8>().write(BODY) };
}

/// # Safety
/// The slot contains DuplexHead and no loan of its sole input field remains.
pub(super) unsafe fn duplex<'a, 'd, P, D, X>(
    slot: super::Entry<'a, 'd, P, D, X>,
) -> super::Entry<'a, 'd, P, D, X>
where
    P: request::Prepared<'d>,
    D: duplex::Session<'d>,
{
    let mut vacant = slot.into_uninit();
    // repr(u8) places the sole field after the tag at the field's alignment.
    let input = unsafe {
        vacant.as_mut_ptr().as_ptr().cast::<u8>()
            .add(align_of::<super::input::Input<'d, D>>())
            .cast::<super::input::Input<'d, D>>()
            .read()
    };
    vacant.insert(Response::Duplex { input })
}
