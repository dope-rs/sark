use crate::{
    conn::event,
    frame::numbers,
    server::{
        ParsedHead, RequestHead,
        response::{guard, opening},
        task::{
            self, Connection,
            input::{Buffered, reject},
            timers::Transitions,
        },
    },
    stream,
};
use o3::depot::array::Index;
use sark_core::{
    body::{admit, credit, flow},
    decode, life,
    manifold::schedule::{Insert, Vacancy},
    request,
    route::{self, guard::Guard},
};
use sark_http::{field::metadata::section::rules, method::Method};
use std::{
    convert::Infallible,
    mem::{self, offset_of},
    ops::ControlFlow,
    ptr::{self, NonNull},
};

/// # Safety
/// The single original row has the selected Buffered<Tag,ParsedHead<Q>,B,Prefix>.
/// The response prefix is vacant and disjoint from the borrowed head and body.
pub(in crate::server) unsafe fn check<
    'row,
    'value,
    'd,
    I,
    Q,
    B,
    Prefix,
    Tag: Copy,
    G,
    S,
    O,
    F,
    E,
    Owner: Copy,
    M,
    P,
    const DUPLEX: bool,
>(
    mut selected: task::raw::Selected<'row, 'value, I, O, 9>,
    method: &Method,
    app: &S,
    ledger: &mut credit::raw::Ledger<'_, O>,
    carrier: &mut Connection<'d, F, E>,
    turn: &mut task::raw::Turn<'_, '_, 'd, Owner, M, P>,
) -> Result<task::raw::Selected<'row, 'value, I, O, 9>, ControlFlow<numbers::ErrorCode>>
where
    I: task::raw::Incoming<'d>,
    Q: route::Schema,
    Q::Head: request::Read<Q>,
    B: guard::raw::Guarded,
    G: Guard<S>,
    O: credit::Origin,
    F: rules::Policy,
    E: event::Evidence,
    M: life::Mode<Owner, stream::Key, Observer: Transitions>,
    P: task::raw::Diagnostics<Owner, M, E, true>,
{
    let metadata = selected.as_mut_ptr();
    let pointer = unsafe { (*metadata.as_ptr()).as_mut_ptr() };
    let (head, body) = if DUPLEX {
        let product = pointer.cast::<opening::raw::Duplex<'d, Tag, ParsedHead<Q>, B>>();
        unsafe {
            (
                NonNull::new_unchecked(ptr::addr_of_mut!((*product.as_ptr()).head)),
                NonNull::new_unchecked(ptr::addr_of_mut!((*product.as_ptr()).body)),
            )
        }
    } else {
        let product = pointer.cast::<decode::raw::Buffered<Tag, ParsedHead<Q>, B, Prefix>>();
        unsafe {
            (
                NonNull::new_unchecked(ptr::addr_of_mut!((*product.as_ptr()).head)),
                NonNull::new_unchecked(ptr::addr_of_mut!((*product.as_ptr()).body)),
            )
        }
    };
    // The approved path only borrows the head; the original row keeps both fields.
    let reply =
        match G::check::<Infallible>(super::view::<Q>(unsafe { head.as_ref() }, method), app) {
            ControlFlow::Continue(()) => return Ok(selected),
            ControlFlow::Break(reply) => reply,
        };
    // SAFETY: on denial head and body transfer once, before the slot can be reused.
    let mut backing = selected.into_uninit();
    let row = unsafe { backing.as_mut_ptr().as_mut().assume_init_read() };
    let body = unsafe { backing.project(body) };
    Err(unsafe {
        reject::raw::denied::<_, _, _, _, _, _, _, _, _, _, true>(
            row, head, body, reply, ledger, carrier, turn,
        )
    })
}

impl<Tag: Copy> task::raw::Guarded<Tag> {
    /// # Safety
    /// The waiting tags select these buffered head and body layouts in the row.
    pub(in crate::server::task) unsafe fn defer<'d, I, Q, C, O>(
        &self,
        row: Result<Vacancy<'_, stream::Key, I, 9>, Insert<stream::Key, ()>>,
        ledger: &credit::raw::Ledger<'_, O>,
        head: ParsedHead<Q>,
        start: admit::Start,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        Q: route::Schema,
        C: flow::raw::Buffer<'d>,
        O: credit::Origin,
    {
        type Waiting<'d, Tag, H, C> =
            Buffered<'d, Tag, H, C, mem::MaybeUninit<crate::server::response::Head<'d>>>;
        let mut row = row.map_err(crate::conn::Error::Incoming)?;
        let mut storage = row.as_mut_ptr().cast::<mem::MaybeUninit<I>>();
        let target = storage.cast::<Waiting<'d, Tag, ParsedHead<Q>, C>>();
        // SAFETY: the exclusive row and its ledger belong to this request store.
        let input = unsafe { ledger.bind_mut(storage.as_mut()) };
        let tag = match unsafe { Waiting::<'d, Tag, ParsedHead<Q>, C>::start(input, start) } {
            ControlFlow::Continue(body) => {
                body.into_uninit();
                self.waiting[0]
            }
            ControlFlow::Break(body) => {
                body.into_uninit();
                self.waiting[1]
            }
        };
        unsafe {
            ptr::addr_of_mut!((*target.as_ptr()).head).write(head);
            ptr::addr_of_mut!((*target.as_ptr()).tag).write(tag);
            row.assume_init()
        }
        .move_to_back(Index::at::<8>());
        Ok(ControlFlow::Continue(()))
    }
}

type CheckedHead<'row, I, Q> =
    Result<(Vacancy<'row, stream::Key, I, 9>, RequestHead<Q>), ControlFlow<numbers::ErrorCode>>;

pub(in crate::server) unsafe fn initial<'row, 'd, I, Q, G, S, O, F, E, Owner: Copy, M, P>(
    row: Result<Vacancy<'row, stream::Key, I, 9>, Insert<stream::Key, ()>>,
    head: ParsedHead<Q>,
    method: &Method,
    app: &S,
    ledger: &mut credit::raw::Ledger<'_, O>,
    carrier: &mut Connection<'d, F, E>,
    turn: &mut task::raw::Turn<'_, '_, 'd, Owner, M, P>,
) -> CheckedHead<'row, I, Q>
where
    I: task::raw::Incoming<'d>,
    Q: route::Schema,
    Q::Head: request::Read<Q>,
    G: Guard<S>,
    O: credit::Origin,
    F: rules::Policy,
    E: event::Evidence,
    M: life::Mode<Owner, stream::Key, Observer: Transitions>,
    P: task::raw::Diagnostics<Owner, M, E, true>,
{
    let Ok(mut row) = row else {
        return Err(ControlFlow::Break(numbers::ErrorCode::EnhanceYourCalm));
    };
    let mut head = mem::ManuallyDrop::new(head);
    let head_ptr = NonNull::from(&mut *head);
    'checked: {
        let checked = super::view::<Q>(unsafe { head_ptr.as_ref() }, method);
        let reply = match G::check::<Infallible>(checked, app) {
            ControlFlow::Continue(()) => break 'checked,
            ControlFlow::Break(reply) => reply,
        };
        let mut unit = row.as_mut_ptr().cast::<()>();
        // SAFETY: this initial row has no live body and retains its original ledger.
        let body = unsafe { ledger.bind_mut(unit.as_mut()).into_slot() };
        return Err(unsafe {
            reject::raw::denied::<_, _, _, _, _, _, _, _, _, _, false>(
                row, head_ptr, body, reply, ledger, carrier, turn,
            )
        });
    }
    let head = mem::ManuallyDrop::into_inner(head);
    let head = <Q::Head as request::Read<Q>>::project(head);
    Ok((row, head))
}

pub(in crate::server) unsafe fn project_request<
    'row,
    'value,
    I,
    Q,
    B,
    Prefix,
    Tag: Copy,
    O,
    const N: usize,
>(
    mut selected: task::raw::Selected<'row, 'value, I, O, N>,
    next: Tag,
) -> task::raw::Selected<'row, 'value, I, O, N>
where
    Q: route::Schema,
    Q::Head: request::Read<Q>,
    O: credit::Origin,
{
    const {
        assert!(
            size_of::<I>() >= size_of::<decode::raw::Buffered<Tag, RequestHead<Q>, B, Prefix>>()
        );
        assert!(
            align_of::<I>() >= align_of::<decode::raw::Buffered<Tag, RequestHead<Q>, B, Prefix>>()
        );
        assert!(
            offset_of!(decode::raw::Buffered<Tag,ParsedHead<Q>,B,Prefix>,prefix)
                == offset_of!(decode::raw::Buffered<Tag,RequestHead<Q>,B,Prefix>,prefix)
        );
    }
    let metadata = selected.as_mut_ptr();
    let pointer = unsafe { (*metadata.as_ptr()).as_mut_ptr() };
    let old = pointer.cast::<decode::raw::Buffered<Tag, ParsedHead<Q>, B, Prefix>>();
    let target = pointer.cast::<decode::raw::Buffered<Tag, RequestHead<Q>, B, Prefix>>();
    let head = unsafe { ptr::addr_of!((*old.as_ptr()).head).read() };
    let head = <Q::Head as request::Read<Q>>::project(head);
    unsafe {
        ptr::copy(
            ptr::addr_of!((*old.as_ptr()).body),
            ptr::addr_of_mut!((*target.as_ptr()).body),
            1,
        );
        ptr::addr_of_mut!((*target.as_ptr()).head).write(head);
        ptr::addr_of_mut!((*target.as_ptr()).tag).write(next);
    }
    selected
}
