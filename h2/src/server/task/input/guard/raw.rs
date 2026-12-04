use crate::{
    conn::event,
    frame::numbers,
    server::{
        ParsedHead, RequestHead,
        response::{guard, opening},
        task::{self, Connection, input::reject, timers::Transitions},
    },
    stream,
};
use o3::{depot::array::Index, mem::slot};
use sark_core::{
    body::{admit, credit, flow},
    decode::incoming,
    life,
    manifold::schedule::{Entry, Vacancy},
    request,
    route::{
        self,
        guard::{Guard, Head},
    },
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
/// Prefix is () for Sync or the existing uninitialized disjoint output for TASK.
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
    const N: usize,
    const TASK: bool,
    const LOCAL: bool,
    const DUPLEX: bool,
>(
    selected: credit::raw::Loan<slot::Occupied<'value, Entry<'row, stream::Key, I, N>>, O>,
    method: &Method,
    app: &S,
    ledger: &mut credit::raw::Ledger<'_, O>,
    carrier: &mut Connection<'d, F, E>,
    owner: Owner,
    mode: &mut M,
    report: &mut P,
) -> Result<
    credit::raw::Loan<slot::Occupied<'value, Entry<'row, stream::Key, I, N>>, O>,
    ControlFlow<numbers::ErrorCode>,
>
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
    P: task::raw::Diagnostics<Owner, M, E, TASK>,
{
    let mut root = mem::ManuallyDrop::new(selected.into_uninit());
    let mut loan = root.reborrow();
    let metadata = loan.as_mut_ptr().cast::<Entry<'row, stream::Key, I, N>>();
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
        let product = pointer.cast::<incoming::raw::Buffered<Tag, ParsedHead<Q>, B, Prefix>>();
        unsafe {
            (
                NonNull::new_unchecked(ptr::addr_of_mut!((*product.as_ptr()).head)),
                NonNull::new_unchecked(ptr::addr_of_mut!((*product.as_ptr()).body)),
            )
        }
    };
    let body = unsafe { loan.project(body).into_slot() };
    let head = unsafe {
        slot::raw::Vacant::new(&mut *head.as_ptr().cast::<mem::MaybeUninit<ParsedHead<Q>>>())
            .assume_init()
    };
    let mut head = mem::ManuallyDrop::new(head);
    let head_ptr = NonNull::from(&mut *head);
    'checked: {
        let borrowed = head.owner().borrow();
        let guarded = Head::from_parts(
            method,
            borrowed.form(),
            Some(borrowed.path()),
            borrowed.authority(),
        );
        let reply = match G::check::<Infallible>(guarded, app) {
            ControlFlow::Continue(()) => break 'checked,
            ControlFlow::Break(reply) => reply,
        };
        let row = unsafe { metadata.as_ptr().read() };
        return Err(unsafe {
            reject::raw::denied::<_, _, _, _, _, _, _, _, _, _, N, true, TASK, LOCAL>(
                row, head_ptr, body, reply, ledger, carrier, owner, mode, report,
            )
        });
    }
    drop(mem::ManuallyDrop::into_inner(head).into_uninit());
    drop(body.into_uninit());
    let mut root = mem::ManuallyDrop::into_inner(root);
    let metadata = root.as_mut_ptr().cast::<Entry<'row, stream::Key, I, N>>();
    Ok(unsafe { root.project(metadata) })
}

/// # Safety
/// The two tags name the original Buffered products in this row.
/// Prefix is () or MaybeUninit<Head>; neither contains an initialized value.
pub(in crate::server::task) unsafe fn initialize_buffered<
    'row,
    'value,
    'd,
    I,
    Tag: Copy,
    H,
    Prefix,
    C,
    O,
    const N: usize,
>(
    row: Vacancy<'row, stream::Key, I, N>,
    mut vacant: credit::raw::Loan<slot::raw::Vacant<'value, I>, O>,
    head: H,
    start: admit::Start,
    [open, finished]: [Tag; 2],
    lane: Index<N>,
) where
    C: flow::raw::Buffer<'d>,
    O: credit::Origin,
{
    let target = vacant.as_mut_ptr().cast::<incoming::raw::Buffered<
        Tag,
        H,
        flow::raw::Receiver<'d, C, Infallible, Infallible>,
        Prefix,
    >>();
    let tag = match unsafe {
        incoming::raw::Buffered::<
            Tag,
            H,
            flow::raw::Receiver<'d, C, Infallible, Infallible>,
            Prefix,
        >::start(vacant.reborrow(), start)
    } {
        ControlFlow::Continue(body) => {
            drop(body.into_uninit());
            open
        }
        ControlFlow::Break(body) => {
            drop(body.into_uninit());
            finished
        }
    };
    unsafe {
        ptr::addr_of_mut!((*target.as_ptr()).head).write(head);
        ptr::addr_of_mut!((*target.as_ptr()).tag).write(tag);
    }
    drop(vacant);
    unsafe { row.assume_init() }.move_to_back(lane);
}

pub(in crate::server) unsafe fn initial<
    'row,
    'value,
    'd,
    I,
    Q,
    G,
    S,
    O,
    F,
    E,
    Owner: Copy,
    M,
    P,
    const N: usize,
    const TASK: bool,
>(
    row: Vacancy<'row, stream::Key, I, N>,
    vacant: credit::raw::Loan<slot::raw::Vacant<'value, I>, O>,
    head: ParsedHead<Q>,
    method: &Method,
    app: &S,
    ledger: &mut credit::raw::Ledger<'_, O>,
    carrier: &mut Connection<'d, F, E>,
    owner: Owner,
    mode: &mut M,
    report: &mut P,
) -> Result<
    (
        Vacancy<'row, stream::Key, I, N>,
        credit::raw::Loan<slot::raw::Vacant<'value, I>, O>,
        RequestHead<Q>,
    ),
    ControlFlow<numbers::ErrorCode>,
>
where
    I: task::raw::Incoming<'d>,
    Q: route::Schema,
    Q::Head: request::Read<Q>,
    G: Guard<S>,
    O: credit::Origin,
    F: rules::Policy,
    E: event::Evidence,
    M: life::Mode<Owner, stream::Key, Observer: Transitions>,
    P: task::raw::Diagnostics<Owner, M, E, TASK>,
{
    let mut head = mem::ManuallyDrop::new(head);
    let head_ptr = NonNull::from(&mut *head);
    'checked: {
        let borrowed = head.owner().borrow();
        let check = Head::from_parts(
            method,
            borrowed.form(),
            Some(borrowed.path()),
            borrowed.authority(),
        );
        let reply = match G::check::<Infallible>(check, app) {
            ControlFlow::Continue(()) => break 'checked,
            ControlFlow::Break(reply) => reply,
        };
        let mut vacant = mem::ManuallyDrop::new(vacant);
        let mut loan = vacant.reborrow();
        let unit = loan.as_mut_ptr().cast::<()>();
        let body = unsafe { loan.project(unit).into_slot() };
        return Err(unsafe {
            reject::raw::denied::<_, _, _, _, _, _, _, _, _, _, N, false, TASK, false>(
                row, head_ptr, body, reply, ledger, carrier, owner, mode, report,
            )
        });
    }
    let head = mem::ManuallyDrop::into_inner(head);
    let head = <Q::Head as request::Read<Q>>::project(head);
    Ok((row, vacant, head))
}

pub(in crate::server) unsafe fn project_request<
    'row,
    'value,
    'd,
    I,
    Q,
    B,
    Prefix,
    Tag: Copy,
    O,
    const N: usize,
>(
    mut selected: credit::raw::Loan<slot::Occupied<'value, Entry<'row, stream::Key, I, N>>, O>,
    next: Tag,
) -> credit::raw::Loan<slot::Occupied<'value, Entry<'row, stream::Key, I, N>>, O>
where
    Q: route::Schema,
    Q::Head: request::Read<Q>,
    O: credit::Origin,
{
    const {
        assert!(
            size_of::<I>() >= size_of::<incoming::raw::Buffered<Tag, RequestHead<Q>, B, Prefix>>()
        );
        assert!(
            align_of::<I>()
                >= align_of::<incoming::raw::Buffered<Tag, RequestHead<Q>, B, Prefix>>()
        );
        assert!(
            offset_of!(incoming::raw::Buffered<Tag,ParsedHead<Q>,B,Prefix>,prefix)
                == offset_of!(incoming::raw::Buffered<Tag,RequestHead<Q>,B,Prefix>,prefix)
        );
    }
    let metadata = selected.as_mut_ptr();
    let pointer = unsafe { (*metadata.as_ptr()).as_mut_ptr() };
    let old = pointer.cast::<incoming::raw::Buffered<Tag, ParsedHead<Q>, B, Prefix>>();
    let target = pointer.cast::<incoming::raw::Buffered<Tag, RequestHead<Q>, B, Prefix>>();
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
