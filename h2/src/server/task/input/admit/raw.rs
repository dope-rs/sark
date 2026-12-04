use crate::{
    conn::{DataBlock, Error},
    frame::numbers::ErrorCode,
    server::{
        self, payload, response,
        task::{self, Connection, identify, timers::Transitions},
    },
    stream,
};
use dope::{core::driver::route::Identity, manifold::network::listener::conn};
use o3::{
    depot::{array::Index, queue::indexed::lanes::entry},
    mem::slot,
};
use sark_core::{
    body::{self, admit, credit, flow},
    life,
    manifold::{
        schedule::{Insert, Runtime},
        task::Storage,
    },
};
use sark_http::{field::metadata::section::rules, request::Id};
use std::{convert::Infallible, mem, ops::ControlFlow, task::Poll};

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
    const LIVE: bool,
>(
    row: entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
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
    M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
{
    match progress {
        Poll::Pending => {
            drop(value.into_uninit());
            let mut row = unsafe { row.assume_init() };
            row.move_to_back(Index::at::<7>());
        }
        Poll::Ready(Ok(())) => {
            drop(value.into_uninit());
            unsafe { row.assume_init() }.unlink::<false>();
        }
        Poll::Ready(Err(error)) => {
            let key = row.key();
            M::diagnostic(mode, &error);
            let code = ErrorCode::from(C::reject(&error));
            let code = match unsafe {
                task::raw::release_request(row, value, ledger, storage.connection, mode)
            } {
                Ok(()) => code,
                Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
            };
            storage.reset(carrier, key, code, mode);
            drop(error);
        }
    }
}

pub(in crate::server::task) unsafe fn rejected<'d, I, C, Tag, O, ID, F, M, H>(
    failure: Insert<stream::Key, ()>,
    fields: H,
    id: Id<'d>,
    start: admit::Start,
    requests: &mut Runtime<stream::Key, I, DataBlock, 9>,
    carrier: &mut Connection<'d, F>,
    ledger: &mut credit::raw::Ledger<'_, O>,
    owner: conn::Id<'d, ID>,
    key: stream::Key,
    status: Tag,
    limits: &server::Config,
    mode: &mut M,
) -> Result<ControlFlow<ErrorCode>, Error>
where
    I: task::raw::Incoming<'d>,
    C: flow::raw::Codec<'d>,
    Tag: Copy,
    O: credit::Origin,
    ID: Identity + 'd,
    F: rules::Policy,
    M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
{
    let released = 'initialized: {
        let error = match start {
            admit::Start::Open(track) => {
                let mut memory = mem::MaybeUninit::uninit();
                match C::start::<
                    Infallible,
                    Infallible,
                    <C::Buffer as flow::raw::Buffer<'d>>::Credit,
                    usize,
                >(
                    slot::raw::Vacant::new(&mut memory),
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
                match flow::raw::Receiver::<'d, C, Infallible, Infallible, admit::Finished>::buffered(
                    slot::raw::Vacant::new(&mut memory), id, track.into(),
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
        let code = C::reject_init(&error).status();
        drop(fields);
        return Ok(
            match unsafe {
                response::raw::Status::<Tag>::queue::<_, conn::Id<'d, ID>, _, _, _, 9, true>(
                    requests,
                    carrier,
                    key,
                    limits.max_outbound_bytes,
                    code,
                    status,
                    mode,
                )
            } {
                Ok(()) => ControlFlow::Continue(()),
                Err(code) => ControlFlow::Break(code),
            },
        );
    };
    let released = released.try_abandon(ledger, &mut mode.body(identify(owner, key)));
    Err(Error::incoming(failure, released))
}
