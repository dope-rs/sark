use crate::{
    session,
    wire::{self, parsing::Rejection, response::Context},
};
use core::{ptr, task::Poll};
use o3::{buffer::storage, mem::slot};
use sark_core::{
    body::{self, admit, credit, flow},
    decode,
    life::exchange,
    route,
};
use sark_http::request;

unsafe impl<'d, Q: route::Schema, T, IKey> session::raw::Buffering<'d, Q>
    for session::raw::BufferedInput<'d, T, Q, IKey, usize, ()>
{
    type Codec = Q::Body;
    type Fields = session::raw::HeadData<Q, storage::Shared>;
    type Id = ();
    type Account = ();
    type Parts = <Q::Body as flow::raw::Buffer<'d>>::Parts;
    type Work<Tag: Copy> = ();
    unsafe fn initialize<'root, const BUILD: bool, Tag: Copy, B, Frame, K: Copy, E>(
        selected: *mut session::raw::BufferedSlot<'d, Q, Self, Tag, K, B, Frame>,
        pages: slot::Occupied<'root, session::raw::Pages<'d, Self::Codec>>,
        head: session::raw::HeadData<Q, storage::Shared>,
        scan: session::raw::Scan<'d, Self::Codec>,
        track: admit::Track<admit::Open, B>,
        response: Context,
        exchange: exchange::Id<K, u64>,
        _id: Self::Id,
        frame: Frame,
        empty: Tag,
        next_tag: Tag,
        _work: Self::Work<Tag>,
        event: E,
    ) -> Result<(), Rejection<'d>>
    where
        B: admit::Extent,
        E: credit::Evidence,
    {
        let output = unsafe {
            slot::raw::Vacant::new(&mut *ptr::addr_of_mut!((*selected).request.body).cast())
        };
        let receiver =
            flow::raw::Receiver::<'d, Self::Codec, (), (), admit::Open, Self::Parts, B>::start(
                output, scan, track,
            );
        unsafe { ptr::addr_of_mut!((*selected).request.head).write(head) };
        unsafe {
            session::raw::Input::publish(
                selected,
                receiver,
                pages,
                response,
                exchange,
                (),
                (),
                frame,
                next_tag,
            )
        };
        let session::raw::Input {
            tag,
            request,
            ingress,
            ..
        } = unsafe { &mut *selected };
        let mut event = event;
        if let Err(failure) = session::raw::append(ingress, &mut request.body, &mut event) {
            *tag = empty;
            unsafe {
                session::raw::discard(request, &mut event);
                ptr::drop_in_place(ingress);
            }
            return Err(Rejection::Failed(failure));
        }
        Ok(())
    }
}

unsafe impl<'d, Q: route::Own<'d, Codec = ()>, T, IKey> session::raw::Buffering<'d, Q>
    for session::raw::DiscardedTaskInput<'d, T, Q, IKey, usize, ()>
{
    type Codec = ();
    type Fields = Q::Fields;
    type Id = request::Id<'d>;
    type Account = ();
    type Parts = ();
    type Work<Tag: Copy> = ();

    unsafe fn initialize<'root, const BUILD: bool, Tag: Copy, B, Frame, K: Copy, E>(
        selected: *mut session::raw::BufferedSlot<'d, Q, Self, Tag, K, B, Frame>,
        pages: slot::Occupied<'root, session::raw::Pages<'d, Self::Codec>>,
        head: session::raw::HeadData<Q, storage::Shared>,
        scan: session::raw::Scan<'d, Self::Codec>,
        track: admit::Track<admit::Open, B>,
        response: Context,
        exchange: exchange::Id<K, u64>,
        id: Self::Id,
        frame: Frame,
        _empty: Tag,
        next_tag: Tag,
        _work: Self::Work<Tag>,
        event: E,
    ) -> Result<(), Rejection<'d>>
    where
        B: admit::Extent,
        E: credit::Evidence,
    {
        let fields = Q::fields(head, id)
            .map_err(|error| Rejection::Close(wire::Failure::Route(Q::reject(error)).body()))?;
        let output = unsafe {
            slot::raw::Vacant::new(&mut *ptr::addr_of_mut!((*selected).request.body).cast())
        };
        let receiver =
            flow::raw::Receiver::<'d, Self::Codec, (), (), admit::Open, Self::Parts, B>::start(
                output, scan, track,
            );
        unsafe { ptr::addr_of_mut!((*selected).request.head).write(fields) };
        unsafe {
            session::raw::Input::publish(
                selected,
                receiver,
                pages,
                response,
                exchange,
                id,
                (),
                frame,
                next_tag,
            )
        };
        drop(event);
        Ok(())
    }
}

unsafe impl<'d, Q: route::Own<'d>, T, IKey> session::raw::Buffering<'d, Q>
    for session::raw::TaskInput<'d, T, Q, IKey, usize, ()>
{
    type Codec = Q::Codec;
    type Fields = Q::Fields;
    type Id = request::Id<'d>;
    type Account = credit::raw::Account;
    type Parts = session::raw::Credit<'d, Q::Codec>;
    type Work<Tag: Copy> = Tag;

    unsafe fn initialize<'root, const BUILD: bool, Tag: Copy, B, Frame, K: Copy, E>(
        selected: *mut session::raw::BufferedSlot<'d, Q, Self, Tag, K, B, Frame>,
        pages: slot::Occupied<'root, session::raw::Pages<'d, Self::Codec>>,
        head: session::raw::HeadData<Q, storage::Shared>,
        scan: session::raw::Scan<'d, Self::Codec>,
        track: admit::Track<admit::Open, B>,
        response: Context,
        exchange: exchange::Id<K, u64>,
        id: Self::Id,
        frame: Frame,
        empty: Tag,
        next_tag: Tag,
        work_tag: Self::Work<Tag>,
        event: E,
    ) -> Result<(), Rejection<'d>>
    where
        B: admit::Extent,
        E: credit::Evidence,
    {
        let fields = Q::fields(head, id)
            .map_err(|error| Rejection::Close(wire::Failure::Route(Q::reject(error)).body()))?;
        let output = unsafe {
            slot::raw::Vacant::new(&mut *ptr::addr_of_mut!((*selected).request.body).cast())
        };
        let receiver = match <Q::Codec as flow::raw::Codec<'d>>::start::<(), (), Self::Parts, B>(
            output, id, scan, track,
        ) {
            Ok(receiver) => receiver,
            Err(error) => {
                let reason =
                    wire::Failure::Route(<Q::Codec as flow::raw::Codec<'d>>::reject_init(&error))
                        .body();
                drop(error);
                drop(fields);
                return Err(Rejection::Close(reason));
            }
        };
        unsafe { ptr::addr_of_mut!((*selected).request.head).write(fields) };
        unsafe {
            session::raw::Input::publish(
                selected,
                receiver,
                pages,
                response,
                exchange,
                id,
                credit::raw::Account::new(),
                frame,
                next_tag,
            )
        };
        let session::raw::Input {
            tag,
            request: decode::raw::Buffered {
                head: fields, body, ..
            },
            account,
            ingress,
            ..
        } = unsafe { &mut *selected };
        account.scope(|mut ledger| {
            let mut event = event;
            let limits = credit::Limits::new(body.bound(), body::DEFAULT_MAX_REQUEST_CHUNKS);
            let mut loan = unsafe { ledger.bind_mut(&mut *body) };
            let reason =
                match flow::raw::Ingress::<'d, <Q::Codec as flow::raw::Codec<'d>>::Buffer>::push_to(
                    ingress,
                    &mut loan,
                    &mut ledger,
                    &mut event,
                    limits,
                    limits,
                ) {
                    Err(flow::PushError::Body(error)) => wire::Failure::task_body(error),
                    Err(flow::PushError::Codec(rejected)) => {
                        let (owner, error) = rejected.into_parts();
                        drop(owner);
                        wire::Failure::Route(<Q::Codec as flow::raw::Codec<'d>>::reject_push(
                            &error,
                        ))
                        .body()
                    }
                    Ok(()) => {
                        if BUILD {
                            let loan = unsafe { ledger.bind_mut(&mut *body) };
                            match flow::raw::Codec::poll_open(
                                loan,
                                &mut ledger,
                                &mut event,
                                body::DEFAULT_BUILD_STEP_BUDGET,
                            ) {
                                Poll::Pending => {
                                    *tag = work_tag;
                                    return Ok(());
                                }
                                Poll::Ready(Ok(())) => return Ok(()),
                                Poll::Ready(Err(error)) => wire::Failure::Route(
                                    <Q::Codec as flow::raw::Codec<'d>>::reject(&error),
                                )
                                .body(),
                            }
                        } else {
                            return Ok(());
                        }
                    }
                };
            *tag = empty;
            let loan = unsafe { ledger.bind_mut(&mut *body).into_slot() };
            let reason =
                unsafe { session::raw::abandon_task(fields, loan, &mut ledger, event, reason) };
            unsafe {
                ptr::drop_in_place(ingress);
            }
            Err(Rejection::Close(reason))
        })
    }
}
