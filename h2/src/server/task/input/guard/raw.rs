use crate::{
    frame::numbers,
    server::{
        ParsedHead, RequestHead, Selected,
        lane::Plan,
        response::{guard, opening},
        task::{self, Buffered, Connection, Layout, input::reject, works::ADMISSION_LANE},
    },
    stream,
};
use o3::depot::array::Index;
use o3::depot::{map::keyed::exact::phase, queue::indexed::lanes::entry};
use sark_core::{
    body::{admit, credit, flow},
    manifold::schedule::Insert,
    request,
    route::{self, guard::Guard},
};
use sark_http::method::Method;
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
    G,
    S,
    O,
    X,
    const DUPLEX: bool,
>(
    mut selected: Selected<'row, 'value, I, O, 9>,
    method: &Method,
    app: &S,
    ledger: &mut credit::raw::Ledger<'_, O>,
    carrier: &mut Connection<'d, X::Fields, X::Evidence>,
    turn: &mut task::raw::Turn<'_, '_, 'd, X>,
) -> Result<Selected<'row, 'value, I, O, 9>, ControlFlow<numbers::ErrorCode>>
where
    I: task::raw::Incoming<'d>,
    Q: route::Schema,
    Q::Head: request::Read<Q>,
    B: guard::raw::Guarded,
    G: Guard<S>,
    O: credit::Origin,
    X: Plan<'d>,
    X::Report: task::raw::Diagnostics<X::Conn, X::Mode, X::Evidence, true>,
{
    let metadata = selected.as_mut_ptr();
    let pointer = unsafe { (*metadata.as_ptr()).as_mut_ptr() };
    let (head, body) = if DUPLEX {
        let product = pointer.cast::<opening::raw::Duplex<'d, I::Tag, ParsedHead<Q>, B>>();
        unsafe {
            (
                NonNull::new_unchecked(ptr::addr_of_mut!((*product.as_ptr()).head)),
                NonNull::new_unchecked(ptr::addr_of_mut!((*product.as_ptr()).body)),
            )
        }
    } else {
        let product = pointer.cast::<Layout<'d, I, ParsedHead<Q>, B>>();
        unsafe {
            (
                NonNull::new_unchecked(ptr::addr_of_mut!((*product.as_ptr()).head)),
                NonNull::new_unchecked(ptr::addr_of_mut!((*product.as_ptr()).body)),
            )
        }
    };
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
        reject::raw::denied::<_, _, _, _, _, _, phase::Occupied>(
            row, head, body, reply, ledger, carrier, turn,
        )
    })
}

/// # Safety
/// The waiting tags select these buffered head and body layouts in the row.
pub(in crate::server::task) unsafe fn defer<'d, I, Q, C, O>(
    waiting: &[I::Tag; 2],
    row: Result<entry::raw::Slot<'_, stream::Key, I, 9, phase::Vacant>, Insert<stream::Key, ()>>,
    ledger: &credit::raw::Ledger<'_, O>,
    head: ParsedHead<Q>,
    start: admit::Start,
) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
where
    I: task::raw::Incoming<'d>,
    Q: route::Schema,
    C: flow::raw::Buffer<'d>,
    O: credit::Origin,
{
    let mut row = row.map_err(crate::conn::Error::Incoming)?;
    let mut storage = row.as_mut_ptr().cast::<mem::MaybeUninit<I>>();
    let target = storage.cast::<Buffered<'d, I, ParsedHead<Q>, C>>();
    // SAFETY: the exclusive row and its ledger belong to this request store.
    let input = unsafe { ledger.bind_mut(storage.as_mut()) };
    let tag = match unsafe { Buffered::<'d, I, ParsedHead<Q>, C>::start(input, start) } {
        ControlFlow::Continue(body) => {
            body.into_uninit();
            waiting[0]
        }
        ControlFlow::Break(body) => {
            body.into_uninit();
            waiting[1]
        }
    };
    unsafe {
        ptr::addr_of_mut!((*target.as_ptr()).head).write(head);
        ptr::addr_of_mut!((*target.as_ptr()).tag).write(tag);
        row.assume_init()
    }
    .move_to_back(Index::at::<ADMISSION_LANE>());
    Ok(ControlFlow::Continue(()))
}

type CheckedHead<'row, I, Q> = Result<
    (
        entry::raw::Slot<'row, stream::Key, I, 9, phase::Vacant>,
        RequestHead<Q>,
    ),
    ControlFlow<numbers::ErrorCode>,
>;

pub(in crate::server) unsafe fn initial<'row, 'd, I, Q, G, S, O, X>(
    row: Result<entry::raw::Slot<'row, stream::Key, I, 9, phase::Vacant>, Insert<stream::Key, ()>>,
    head: ParsedHead<Q>,
    method: &Method,
    app: &S,
    ledger: &mut credit::raw::Ledger<'_, O>,
    carrier: &mut Connection<'d, X::Fields, X::Evidence>,
    turn: &mut task::raw::Turn<'_, '_, 'd, X>,
) -> CheckedHead<'row, I, Q>
where
    I: task::raw::Incoming<'d>,
    Q: route::Schema,
    Q::Head: request::Read<Q>,
    G: Guard<S>,
    O: credit::Origin,
    X: Plan<'d>,
    X::Report: task::raw::Diagnostics<X::Conn, X::Mode, X::Evidence, true>,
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
            reject::raw::denied::<_, _, _, _, _, _, phase::Vacant>(
                row, head_ptr, body, reply, ledger, carrier, turn,
            )
        });
    }
    let head = mem::ManuallyDrop::into_inner(head);
    let head = <Q::Head as request::Read<Q>>::project(head);
    Ok((row, head))
}

pub(in crate::server) unsafe fn project_request<'d, 'row, 'value, I, Q, B, O>(
    mut selected: Selected<'row, 'value, I, O, 9>,
    next: I::Tag,
) -> Selected<'row, 'value, I, O, 9>
where
    I: task::raw::Incoming<'d>,
    Q: route::Schema,
    Q::Head: request::Read<Q>,
    O: credit::Origin,
{
    const {
        assert!(size_of::<I>() >= size_of::<Layout<'d, I, RequestHead<Q>, B>>());
        assert!(align_of::<I>() >= align_of::<Layout<'d, I, RequestHead<Q>, B>>());
        assert!(
            offset_of!(Layout<'d, I, ParsedHead<Q>, B>, prefix)
                == offset_of!(Layout<'d, I, RequestHead<Q>, B>, prefix)
        );
    }
    let metadata = selected.as_mut_ptr();
    let pointer = unsafe { (*metadata.as_ptr()).as_mut_ptr() };
    let old = pointer.cast::<Layout<'d, I, ParsedHead<Q>, B>>();
    let target = pointer.cast::<Layout<'d, I, RequestHead<Q>, B>>();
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
