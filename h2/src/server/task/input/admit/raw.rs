use crate::{
    conn::Error,
    frame::numbers::ErrorCode,
    server::{
        RequestHead,
        task::{self, Connection, input::reject, works::BUILD_LANE},
    },
    stream,
};
use dope::{core::driver::route::Identity, manifold::network::listener::conn};
use o3::depot::array::Index;
use o3::{depot::queue::indexed::lanes::entry, mem::slot};
use sark_core::{
    deadline::control::Transitions,
    body::{self, admit, credit, flow},
    life::{self, exchange},
    manifold::{schedule::Insert, task::Storage},
    route,
};
use sark_http::{field::metadata::section::rules, request::Id};
use std::{convert::Infallible, mem, task::Poll};

pub(in crate::server) unsafe fn opened<
    'row,
    'value,
    'slot,
    'brand,
    'd,
    ID,
    I,
    Flat,
    Case,
    C,
    B,
    O,
    F,
    M,
    Stage: entry::raw::Phase,
>(
    row: entry::raw::Slot<'row, stream::Key, I, 9, Stage>,
    value: credit::raw::Loan<slot::Occupied<'value, B>, O>,
    progress: Poll<Result<(), C::Error>>,
    ledger: &mut credit::raw::Ledger<'_, O>,
    carrier: &mut Connection<'d, F>,
    storage: task::raw::Streams<'slot, 'brand, 'd, Flat, ID, Case, &'slot mut Flat::Quotas>,
    mode: &mut M,
) where
    ID: Identity + 'd,
    O: credit::Origin,
    B: body::Release,
    C: flow::raw::Codec<'d>,
    F: rules::Policy,
    Flat: Storage<'d>,
    M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions<stream::Key>>,
{
    match progress {
        Poll::Pending => {
            value.into_uninit();
            let mut row = unsafe { row.assume_init() };
            row.move_to_back(Index::at::<BUILD_LANE>());
        }
        Poll::Ready(Ok(())) => {
            value.into_uninit();
            unsafe { row.assume_init() }.idle();
        }
        Poll::Ready(Err(error)) => {
            let key = row.key();
            M::diagnostic(mode, &error);
            let code = ErrorCode::from(flow::raw::Failure::reject(&error));
            let call = task::identify(storage.connection, key);
            let code = unsafe { task::raw::release_request(row, value, ledger, call, mode, code) };
            storage.reset(carrier, key, code, mode);
            drop(error);
        }
    }
}

pub(in crate::server::task) fn rejected<'d, Q, O, ID, M>(
    failure: Insert<stream::Key, ()>,
    head: RequestHead<Q>,
    id: Id<'d>,
    start: admit::Start,
    ledger: &mut credit::raw::Ledger<'_, O>,
    call: exchange::Id<conn::Id<'d, ID>, stream::Key>,
    mode: &mut M,
) -> Result<ErrorCode, Error>
where
    Q: route::Own<'d, Infallible, Infallible>,
    O: credit::Origin,
    ID: Identity + 'd,
    M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions<stream::Key>>,
{
    use sark_core::body::flow::raw::Codec;
    let fields = match super::fields::<Q>(head, id) {
        Ok(fields) => fields,
        Err(_) => return Ok(reject::raw::rejected(failure)),
    };
    let released = 'initialized: {
        let _error = match start {
            admit::Start::Open(track) => {
                let mut memory = mem::MaybeUninit::uninit();
                match Q::Codec::start::<
                    Infallible,
                    Infallible,
                    <task::Buffer<'d, Q> as flow::raw::Buffer<'d>>::Credit,
                    usize,
                >(
                    slot::Vacant::new(&mut memory),
                    id,
                    Default::default(),
                    track,
                ) {
                    Ok(body) => {
                        let mut body = mem::ManuallyDrop::new(body);
                        let body = unsafe { ledger.bind_mut(body.get_mut()).into_slot() };
                        drop(fields);
                        break 'initialized body.release();
                    }
                    Err(error) => error,
                }
            }
            admit::Start::Finished(track) => {
                let mut memory = mem::MaybeUninit::uninit();
                match flow::raw::Receiver::<'d, Q::Codec, Infallible, Infallible, admit::Finished>::buffered(
                    slot::Vacant::new(&mut memory), id, track.into(),
                ) {
                    Ok(body) => {
                        let mut body = mem::ManuallyDrop::new(body);
                        let body = unsafe { ledger.bind_mut(body.get_mut()).into_slot() };
                        drop(fields);
                        break 'initialized body.release();
                    }
                    Err(error) => error,
                }
            }
        };
        drop(fields);
        return Ok(reject::raw::rejected(failure));
    };
    let released = released.try_abandon(ledger, &mut mode.body(call));
    Err(Error::incoming(failure, released))
}
