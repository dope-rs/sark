use std::ops;

use dope::{core::driver::route::Identity, manifold::network::listener::conn};
use o3::buffer::resident;
use sark_core::{
    body, duplex::input::PushError, life,
    manifold::{schedule, stream::Boundary},
};
use sark_http::field::metadata::section::rules;

use crate::{
    conn::{self as connection, event},
    frame::numbers,
    server::{
        state,
        task::{app::drive::{Drive, Input}, response::{self, input}, *},
    },
};

pub(super) fn apply<'d, ID, R, Q, F, P>(
    mut drive: Drive<'_, 'd, ID, R, Q>,
    connection: &mut connection::machine::Connection<'d, crate::ServerRole, F, resident::Shared<'d>>,
    stream: crate::stream::Key,
    data: event::DataPayload<'d>,
    boundary: Boundary,
    report: &mut P,
) -> Result<(), connection::Error>
where
    ID: Identity + 'd,
    R: Application<'d, ID>,
    Q: state::Transitions<conn::Id<'d, ID>>,
    F: rules::Policy,
    P: crate::server::app::Response<conn::Id<'d, ID>>,
{
    let book = &mut *drive.state;
    let selected = book.incoming.entry(stream);
    book.body_credit.scope(|mut ledger| {
        let mut selected = selected.map(std::mem::ManuallyDrop::new);
        let input = selected.as_mut().map(|selected| {
            // This slot and account are the two fields of the same selected Book.
            unsafe { ledger.bind_mut(&mut **selected).into_slot() }
        });
        let mut native = Input {
            conn: drive.conn,
            parent: drive.parent,
            limits: drive.limits,
            tasks: drive.tasks,
            index: drive.index,
            native: connection,
            responses: &mut book.responses,
            build_ready: &mut book.build_ready,
            admission_ready: &mut book.admission_ready,
            origin: std::marker::PhantomData,
        };
        push(drive.router.as_mut(), input, &mut ledger, &mut native, drive.mode, stream, data, boundary, report)
    })
}

pub(super) fn push<'d, ID, R, Q, F, O, P>(
    mut router: std::pin::Pin<&mut R>,
    selected: Option<body::credit::Loan<
        o3::mem::slot::Occupied<'_, IncomingSlot<'_, R::Incoming>>, O,
    >>,
    ledger: &mut body::credit::raw::Ledger<'_, O>,
    native: &mut Input<'_, 'd, ID, R, F, O>,
    mode: &mut Q,
    stream: crate::stream::Key,
    data: event::DataPayload<'d>,
    boundary: Boundary,
    report: &mut P,
) -> Result<(), connection::Error>
where
    ID: Identity + 'd,
    R: Application<'d, ID>,
    Q: state::Transitions<conn::Id<'d, ID>>,
    F: rules::Policy,
    O: body::credit::Origin,
    P: crate::server::app::Response<conn::Id<'d, ID>>,
{
    let call = identify(native.conn, stream);
    let data = match response::input::push(
        native.responses, call, data, boundary, mode,
    ) {
        Ok(ops::ControlFlow::Break(())) => return Ok(()),
        Ok(ops::ControlFlow::Continue(data)) => data,
        Err(error) => {
            let code = match error {
                PushError::Buffer(rejected) => {
                    let (data, error) = rejected.into_parts();
                    data.discard();
                    error.code()
                }
                PushError::Finished(data) => {
                    data.discard();
                    numbers::ErrorCode::ProtocolError
                }
                PushError::Finish { input: data, error } => {
                    data.discard();
                    input::finish_error(error)
                }
            };
            let code = match selected {
                Some(selected) => match ingress::discard_bound(
                    selected, native.build_ready, native.admission_ready,
                    ledger, mode.body(call),
                ) {
                    Ok(()) => code,
                    Err(error) => error.code(),
                },
                None => code,
            };
            native.reset(router.as_mut(), stream, code, mode);
            return Ok(());
        }
    };
    let Some(input) = selected else {
        data.discard();
        return Ok(());
    };
    R::push_incoming(
        router, input, ledger, native, mode, data, boundary,
        body::DEFAULT_BUILD_STEP_BUDGET, report,
    )
}

pub(super) fn finish<'d, ID, R, Q, F, P>(
    mut drive: Drive<'_, 'd, ID, R, Q>,
    connection: &mut connection::machine::Connection<'d, crate::ServerRole, F, resident::Shared<'d>>,
    stream: crate::stream::Key,
    report: &mut P,
) -> Result<(), connection::Error>
where
    ID: Identity + 'd,
    R: Application<'d, ID>,
    Q: state::Transitions<conn::Id<'d, ID>>,
    F: rules::Policy,
    P: crate::server::app::Response<conn::Id<'d, ID>>,
{
    let call = identify(drive.conn, stream);
    let book = &mut *drive.state;
    let Some(selected) = book.incoming.entry(stream) else {
        let Some(mut response) = book.responses.entry(stream) else { return Ok(()); };
        drive.mode.observe(life::Event::InputFinished(call));
        let result = match response.get_mut() {
            response::Response::Duplex { input } => {
                let result = input.finish();
                if result.is_ok() {
                    response.activate(schedule::Activation::data(None));
                }
                response::Duplex::Applied(result)
            }
            value => value.finish(),
        };
        if let response::Duplex::Applied(Err(error)) = result {
            drop(response);
            drive.reset(connection, stream, input::finish_error(error));
        }
        return Ok(());
    };
    drive.mode.observe(life::Event::InputFinished(call));
    book.body_credit.scope(|mut ledger| {
        let mut selected = std::mem::ManuallyDrop::new(selected);
        // EOF consumes exactly the live input selected from this Book.
        let input = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
        let mut native = Input {
            conn: drive.conn,
            parent: drive.parent,
            limits: drive.limits,
            tasks: drive.tasks,
            index: drive.index,
            native: connection,
            responses: &mut book.responses,
            build_ready: &mut book.build_ready,
            admission_ready: &mut book.admission_ready,
            origin: std::marker::PhantomData,
        };
        R::finish_incoming(
            drive.router.as_mut(), input, &mut ledger, &mut native, drive.mode,
            body::DEFAULT_BUILD_STEP_BUDGET, report,
        )
    })
}
