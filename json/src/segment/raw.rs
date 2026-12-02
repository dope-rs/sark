use std::{
    convert::Infallible,
    marker,
    mem::{ManuallyDrop, MaybeUninit},
    ops::ControlFlow,
    ptr,
    task::Poll,
};

use o3::{base::marker::ThreadBound, buffer::segments, mem::slot};

use super::{Decode, Decoder, Field, Order, Phase, input::Input, scanner, state};

const fn tag(phase: Phase<'static, (), (), ()>) -> u8 {
    let phase = ManuallyDrop::new(phase);
    // SAFETY: repr(u8) places the initialized discriminant in the first byte.
    unsafe { *ptr::from_ref(&phase).cast::<u8>() }
}

#[repr(C)]
struct Scan<'d> {
    tag: u8,
    value: scanner::Scanning<'d>,
}

pub(super) fn initialize<'a, 'd, T: Decode<C>, C: Copy, E, W>(
    mut output: slot::raw::Vacant<'a, Decoder<'d, T, C, E, W>>,
    input: Input<'d>,
    fields: &'d [Field<'d>],
    order: Order,
    values: Vec<Option<state::Value>>,
    context: C,
) -> slot::Occupied<'a, Decoder<'d, T, C, E, W>> {
    let decoder = output.get_mut().as_mut_ptr();
    // SAFETY: Scan is the repr(u8) variant's C-layout payload. Publication follows initialization.
    unsafe {
        let phase = ptr::addr_of_mut!((*decoder).phase);
        let scan = ptr::addr_of_mut!((*phase.cast::<Scan<'d>>()).value);
        ptr::addr_of_mut!((*scan).input).write(input);
        ptr::addr_of_mut!((*scan).cursor).write(super::Cursor::new());
        ptr::addr_of_mut!((*scan).state).write(super::State::Leading);
        let selection = ptr::addr_of_mut!((*scan).selection);
        ptr::addr_of_mut!((*selection).fields).write(fields);
        ptr::addr_of_mut!((*selection).order).write(order);
        ptr::addr_of_mut!((*selection).next).write(0);
        ptr::addr_of_mut!((*selection).values).write(values);
        ptr::addr_of_mut!((*selection).comma).write(false);
        ptr::addr_of_mut!((*scan).stream).write(scanner::Stream::new());
        phase.cast::<u8>().write(const { tag(Phase::Scan(())) });
        ptr::addr_of_mut!((*decoder).context).write(context);
        ptr::addr_of_mut!((*decoder).bytes).write(0);
        ptr::addr_of_mut!((*decoder).chunks).write(segments::Count::EMPTY);
        ptr::addr_of_mut!((*decoder).marker).write(marker::PhantomData);
        ptr::addr_of_mut!((*decoder).bound).write(ThreadBound::NEW);
        output.assume_init()
    }
}

pub(super) fn close<'a, 'd, T: Decode<C>, C: Copy>(
    owner: slot::Occupied<'a, Decoder<'d, T, C, Infallible, ()>>,
) -> slot::Occupied<'a, Decoder<'d, T, C>> {
    const {
        assert!(
            std::mem::size_of::<Phase<'d, T::State<'d>, Infallible>>()
                == std::mem::size_of::<Phase<'d, T::State<'d>, ()>>()
        );
        assert!(
            std::mem::align_of::<Phase<'d, T::State<'d>, Infallible>>()
                == std::mem::align_of::<Phase<'d, T::State<'d>, ()>>()
        );
    }
    let mut vacant = ManuallyDrop::new(owner.into_uninit());
    let value = vacant.get_mut().as_mut_ptr().cast::<Decoder<'d, T, C>>();
    // SAFETY: both zero-sized tokens have alignment one. repr(C) Decoder and the
    // repr(u8) variants have identical layouts. Open inhabits only Empty, Scan,
    // or Release, which contain neither token and remain valid without writes.
    unsafe { slot::raw::Vacant::new(&mut *value.cast::<MaybeUninit<Decoder<'d, T, C>>>()).assume_init() }
}

const _: () = {
    assert!(std::mem::size_of::<()>() == 0);
    assert!(std::mem::size_of::<Infallible>() == 0);
    assert!(std::mem::align_of::<()>() == 1);
    assert!(std::mem::align_of::<Infallible>() == 1);
};

// SAFETY: value is the active payload of phase, borrowed by the matching arm.
pub(super) unsafe fn take<S, E, T>(phase: *mut Phase<'_, S, E>, value: &mut T) -> T {
    let value = unsafe { ptr::read(value) };
    unsafe { ptr::write(phase, Phase::Empty) };
    value
}

// SAFETY: Build and ReleaseBuild carry the same ordered (S, E) fields.
pub(super) unsafe fn cancel<S, E>(phase: *mut Phase<'_, S, E>) {
    unsafe {
        phase
            .cast::<u8>()
            .write(const { tag(Phase::ReleaseBuild((), ())) })
    };
}

// SAFETY: state is the exact Build payload; the parent is inaccessible during step.
pub(super) unsafe fn materialize<'d, S: super::Materialize<'d, T>, T, E, W>(
    phase: *mut Phase<'d, S, E>,
    state: &mut S,
    end: E,
    budget: std::num::NonZero<usize>,
) -> Poll<Result<ControlFlow<(E, T), W>, crate::parsing::Error<'d>>> {
    let value = ptr::from_mut(state).cast::<MaybeUninit<S>>();
    let owner = unsafe { slot::raw::Vacant::new(&mut *value).assume_init() };
    let output = match S::step(owner, budget) {
        super::Outcome::Pending(owner) => {
            drop(owner.into_uninit());
            return Poll::Pending;
        }
        super::Outcome::Ready(value) => Poll::Ready(Ok(ControlFlow::Break((end, value)))),
        super::Outcome::Failed(error) => Poll::Ready(Err(error)),
    };
    unsafe { ptr::write(phase, Phase::Empty) };
    output
}

pub(super) fn ready<'d, T>(
    owner: slot::Occupied<'_, super::Ready<'d, T>>,
) -> Result<T, crate::parsing::Error<'d>> {
    let mut vacant = owner.into_uninit();
    let owner = vacant.get_mut().as_mut_ptr();
    // SAFETY: the exact concrete owner has no custom Drop; each field is consumed once.
    unsafe {
        ptr::drop_in_place(ptr::addr_of_mut!((*owner).release));
        ptr::read(ptr::addr_of!((*owner).value))
    }
}

// The document is transferred; completed projection storage is retired in place.
pub(super) fn project<'d>(
    owner: slot::Occupied<'_, super::Project<'d>>,
    input: Input<'d>,
) -> (super::Document<'d>, super::Admitted<'d>) {
    let mut vacant = owner.into_uninit();
    let owner = vacant.get_mut().as_mut_ptr();
    // SAFETY: these are the two owning fields; error and field are non-owning values.
    unsafe {
        let document = ptr::read(ptr::addr_of!((*owner).doc));
        ptr::drop_in_place(ptr::addr_of_mut!((*owner).parts));
        (document, super::Admitted { input })
    }
}
