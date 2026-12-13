use crate::{
    conn::Error,
    frame::numbers::ErrorCode,
    server::{
        RequestHead, Selected, Target,
        task::{self, Connection, run, works::BUILD_LANE},
    },
};
use dope::{core::driver::route::Identity, manifold::network::listener::conn};
use o3::depot::{array::Index, map::keyed::exact::Refusal};
use sark_core::{
    body::{credit, flow},
    http::{field::metadata::section::rules, payload::response::status::Code},
    life,
    manifold::{
        deadline::control::Transitions,
        task::{Storage, entry::Scope},
    },
    request::{Id, Projection},
    route,
};
use std::{convert::Infallible, task::Poll};

pub(in crate::server) fn opened<'row, 'slot, 'd, ID, I, P, Case, C, O, F, M>(
    mut row: Selected<'row, I>,
    progress: Poll<Result<(), C::Error>>,
    ledger: &mut credit::Ledger<'_, O>,
    carrier: &mut Connection<'d, F>,
    storage: run::Streams<'slot, 'd, P, ID, Case, &'slot mut <P::Value as Storage>::Quotas>,
    mode: &mut M,
) where
    ID: Identity + 'd,
    O: credit::Origin,
    I: run::Reset<'d, O>,
    C: flow::Codec<'d>,
    F: rules::Policy,
    P: Scope<'d, Target = Target<'d, ID>, Value: Storage>,
    M: life::Mode<conn::Id<'d, ID>, crate::Key, Observer: Transitions<crate::Key>>,
{
    match progress {
        Poll::Pending => row.move_to_back(Index::at::<BUILD_LANE>()),
        Poll::Ready(Ok(())) => row.idle(),
        Poll::Ready(Err(error)) => {
            let key = row.key();
            M::diagnostic(mode, &error);
            let code = ErrorCode::CODES.reject(flow::Failure::reject(&error));
            let call = task::identify(storage.connection, key);
            let code =
                run::release_request(run::Reset::release(row.remove()), ledger, call, mode, code);
            storage.reset(carrier, key, code, mode);
            drop(error);
        }
    }
}

pub(in crate::server::task) fn rejected<'d, Q>(
    failure: Refusal<crate::Key>,
    head: RequestHead<Q>,
    id: Id<'d>,
) -> Result<ErrorCode, Error>
where
    Q: route::Own<'d, Infallible, Infallible>,
{
    match fields::<Q>(head, id) {
        Ok(_) => Err(Error::Incoming(failure)),
        Err(_) => Ok(ErrorCode::InternalError),
    }
}

pub(in crate::server::task) fn fields<'d, Q>(
    head: RequestHead<Q>,
    id: Id<'d>,
) -> Result<Q::Fields, Code>
where
    Q: route::Own<'d, Infallible, Infallible>,
{
    Q::fields(Q::Head::retain(head), id).map_err(|error| Q::reject(error).status())
}
