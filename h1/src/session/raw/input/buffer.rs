use crate::{
    session,
    wire::{self, parsing::Rejection, response::Context},
};
use core::{ptr, task::Poll};
use o3::{buffer::storage, mem::slot};
use sark_core::{
    body::{self, admit, credit, flow},
    decode,
    life::{self, exchange, sequence},
    route,
};
use sark_http::request;

#[derive(Clone, Copy)]
pub struct Message<K, I> {
    pub response: Context,
    pub exchange: exchange::Id<K, u64>,
    pub id: I,
}

pub struct InputRoute<T, W> {
    pub(in crate::session::raw) limits: &'static sark_http::h1::chunk::Limit,
    pub(in crate::session::raw) empty: T,
    pub(in crate::session::raw) fixed: (T, W),
    pub(in crate::session::raw) chunked: (T, W),
}

pub struct Partial<'slot, 'd, C: flow::raw::Codec<'d>, B: admit::Extent, Frame, T, W> {
    pub(in crate::session::raw) pages: slot::Occupied<'slot, session::raw::Pages<'d, C>>,
    pub(in crate::session::raw) scan: session::raw::Scan<'d, C>,
    pub(in crate::session::raw) track: admit::Track<admit::Open, B>,
    pub(in crate::session::raw) frame: Frame,
    pub(in crate::session::raw) empty: T,
    pub(in crate::session::raw) phase: (T, W),
}

impl<O, H: Copy, P: Copy> session::raw::Parsed<O, H, P> {
    /// # Safety
    /// The stored layout and fields identify the unchanged head in this origin.
    pub(in crate::session) unsafe fn retained<
        'input,
        'cursor: 'input,
        'fresh: 'input,
        const FRESH: bool,
        Q,
        Line,
    >(
        &self,
    ) -> Result<session::raw::HeadData<Q, storage::Shared>, wire::Failure>
    where
        Q: route::Schema<RawHeaders = H, RawParams = P>,
        O: session::raw::ReadHead<'input, 'cursor, 'fresh, FRESH, Q, Q::Head, Line>,
    {
        unsafe {
            self.origin
                .retained(self.end.wire_len(), self.layout, self.params, self.fields)
        }
    }
}

impl<Tag: Copy, K: Copy, A, H, R, I: Copy, G, F>
    super::Input<Tag, Context, exchange::Id<K, u64>, A, decode::raw::Buffered<(), H, R, I>, G, F>
{
    /// # Safety
    /// The initialized head and the two field owners occupy the same vacant request root.
    unsafe fn publish(
        selected: *mut Self,
        receiver: slot::Occupied<'_, R>,
        pages: slot::Occupied<'_, G>,
        message: Message<K, I>,
        account: A,
        frame: F,
        tag: Tag,
    ) {
        receiver.into_uninit();
        pages.into_uninit();
        unsafe {
            ptr::addr_of_mut!((*selected).response).write(message.response);
            ptr::addr_of_mut!((*selected).exchange).write(message.exchange);
            ptr::addr_of_mut!((*selected).request.tag).write(());
            ptr::addr_of_mut!((*selected).request.prefix).write(message.id);
            ptr::addr_of_mut!((*selected).account).write(account);
            ptr::addr_of_mut!((*selected).frame).write(frame);
            ptr::addr_of_mut!((*selected).tag).write(tag);
        }
    }

    /// # Safety
    /// The selected request's head and receiver have already surrendered their destruction rights.
    pub(super) unsafe fn retire<L: sequence::Mode<K>>(
        selected: *mut Self,
        exchange: exchange::Id<K, u64>,
        life: &mut L,
    ) {
        exchange.retire(life, life::Outcome::Cancelled);
        unsafe {
            ptr::drop_in_place(ptr::addr_of_mut!((*selected).ingress));
            ptr::drop_in_place(ptr::addr_of_mut!((*selected).account));
            ptr::drop_in_place(ptr::addr_of_mut!((*selected).frame));
        }
    }
}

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
        partial: Partial<'root, 'd, Self::Codec, B, Frame, Tag, Self::Work<Tag>>,
        head: session::raw::HeadData<Q, storage::Shared>,
        message: Message<K, Self::Id>,
        event: E,
    ) -> Result<(), Rejection<'d>>
    where
        B: admit::Extent,
        E: credit::Evidence,
    {
        let Partial {
            pages,
            scan,
            track,
            frame,
            empty,
            phase: (next_tag, _),
        } = partial;
        let output = unsafe {
            slot::raw::Vacant::new(&mut *ptr::addr_of_mut!((*selected).request.body).cast())
        };
        let receiver =
            flow::raw::Receiver::<'d, Self::Codec, (), (), admit::Open, Self::Parts, B>::start(
                output, scan, track,
            );
        unsafe { ptr::addr_of_mut!((*selected).request.head).write(head) };
        unsafe {
            session::raw::Input::publish(selected, receiver, pages, message, (), frame, next_tag)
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
        partial: Partial<'root, 'd, Self::Codec, B, Frame, Tag, Self::Work<Tag>>,
        head: session::raw::HeadData<Q, storage::Shared>,
        message: Message<K, Self::Id>,
        event: E,
    ) -> Result<(), Rejection<'d>>
    where
        B: admit::Extent,
        E: credit::Evidence,
    {
        let Partial {
            pages,
            scan,
            track,
            frame,
            empty: _,
            phase: (next_tag, _),
        } = partial;
        let fields = Q::fields(head, message.id)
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
            session::raw::Input::publish(selected, receiver, pages, message, (), frame, next_tag)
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
        partial: Partial<'root, 'd, Self::Codec, B, Frame, Tag, Self::Work<Tag>>,
        head: session::raw::HeadData<Q, storage::Shared>,
        message: Message<K, Self::Id>,
        event: E,
    ) -> Result<(), Rejection<'d>>
    where
        B: admit::Extent,
        E: credit::Evidence,
    {
        let Partial {
            pages,
            scan,
            track,
            frame,
            empty,
            phase: (next_tag, work_tag),
        } = partial;
        let fields = Q::fields(head, message.id)
            .map_err(|error| Rejection::Close(wire::Failure::Route(Q::reject(error)).body()))?;
        let output = unsafe {
            slot::raw::Vacant::new(&mut *ptr::addr_of_mut!((*selected).request.body).cast())
        };
        let receiver = match <Q::Codec as flow::raw::Codec<'d>>::start::<(), (), Self::Parts, B>(
            output, message.id, scan, track,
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
                message,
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
