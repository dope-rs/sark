use core::{mem::{self, MaybeUninit}, num::NonZero, ptr::{self, NonNull}};

use o3::{buffer::{resident, segments::Shape}, mem::slot};

use super::{Construction, Progress, State};
use crate::{
    body::{
        self, Ready, Step, buffered::BufferedRequest, credit::Loan,
        stream::Stream,
    },
    manifold::stream::Boundary,
    route::{self, TaskBuild},
};

#[repr(C)]
struct ReadyLayout<T> {
    tag: u8,
    value: T,
}

impl<'d, B: TaskBuild<'d>> Construction<'d, B> {
    pub(in crate::body) fn step(
        &mut self,
        budget: NonZero<usize>,
        input: Boundary,
    ) -> Progress<'_, Self, B::StepError> {
        let state = ptr::addr_of_mut!(self.state);
        let released = match &mut self.state {
            State::Ready(_) => return Progress::Ready(Ready(self)),
            State::Building(build) => match build.poll(budget, input) {
                Step::NeedInput { released } => return Progress::NeedInput { released },
                Step::Pending { released } => return Progress::Pending { released },
                Step::Failed { error, released } => {
                    return Progress::Failed { error, released };
                }
                Step::Ready { output: part, released } => {
                    // The live exclusive Construction loan remains outside B.
                    // No parent access or normal exit occurs before Ready is written.
                    let build = unsafe { ptr::read(build) };
                    let output = build.finish(part);
                    unsafe { ptr::write(state, State::Ready(output)) };
                    released
                }
            },
        };
        Progress::Built { ready: Ready(self), released }
    }
}

pub(in crate::body) fn output_slot<'a, 'd, B: TaskBuild<'d>>(
    ready: Ready<slot::Occupied<'a, Stream<Construction<'d, B>>>, true>,
) -> slot::Occupied<'a, B::Output> {
    let mut vacant = ready.0.into_uninit();
    let receiver = vacant.get_mut().as_mut_ptr();
    let state = unsafe { ptr::addr_of_mut!((*receiver).build.state) };
    let output = unsafe {
        ptr::addr_of_mut!((*state.cast::<ReadyLayout<B::Output>>()).value)
    };
    mem::forget(vacant);
    // Ready authenticates this exact repr(u8) payload and all credit is drained.
    unsafe { slot::Vacant::new(&mut *output.cast::<MaybeUninit<B::Output>>()).assume_init() }
}

pub(in crate::body) fn buffered_output<'d, R: route::Own>(
    ready: Ready<slot::Occupied<'_, BufferedRequest<'d, R>>, true>,
) -> R::Input<'d> {
    let mut vacant = ready.0.into_uninit();
    let receiver = vacant.get_mut().as_mut_ptr();
    let len = unsafe { (*receiver).body.state.logical_len() };
    let id = unsafe { (*receiver).id };
    let storage = unsafe { ptr::read(ptr::addr_of!((*receiver).body.storage)) };
    let head = unsafe { ptr::read(ptr::addr_of!((*receiver).head)) };
    mem::forget(vacant);
    let source = match storage {
        Some(source) => source,
        None => Shape::<resident::Shared<'d>>::Empty,
    };
    R::buffered(head, id, body::Body { source, len })
}

impl<'a, T> Ready<&'a mut T, true> {
    /// # Safety
    /// Retire this exact field's parent destructor before transferring its sole custody.
    pub unsafe fn into_slot(self) -> Ready<slot::Occupied<'a, T>, true> {
        let pointer = ptr::from_mut(self.0);
        Ready(unsafe {
            slot::Vacant::new(&mut *pointer.cast::<MaybeUninit<T>>()).assume_init()
        })
    }

    /// # Safety
    /// The consumed proof must authenticate this exact unchanged selected owner.
    pub unsafe fn project<U>(self, pointer: NonNull<U>) -> Ready<&'a mut U, true> {
        let Ready(_) = self;
        Ready(unsafe { &mut *pointer.as_ptr() })
    }
}

impl<'a, T, O: body::credit::Origin> Ready<Loan<&'a mut T, O>> {
    pub fn as_mut_ptr(&mut self) -> NonNull<T> {
        self.0.as_mut_ptr()
    }

    /// # Safety
    /// The consumed proof must authenticate this exact unchanged selected owner.
    pub unsafe fn project<U>(self, pointer: NonNull<U>) -> Ready<Loan<&'a mut U, O>> {
        Ready(unsafe { self.0.project(pointer) })
    }
}

impl<'a, T> Ready<slot::Occupied<'a, T>, true> {
    pub fn into_inner(self) -> Ready<T, true> {
        Ready(self.0.into_inner())
    }

    pub fn from_slot(owner: slot::Occupied<'a, Ready<T, true>>) -> Self {
        let mut vacant = owner.into_uninit();
        let value = vacant.get_mut().as_mut_ptr().cast::<T>();
        mem::forget(vacant);
        Ready(unsafe {
            slot::Vacant::new(&mut *value.cast::<MaybeUninit<T>>()).assume_init()
        })
    }

    pub fn as_mut_ptr(&mut self) -> NonNull<T> {
        NonNull::from(self.0.get_mut())
    }

    /// # Safety
    /// This is the same selected sole field; all other live fields are already consumed.
    pub unsafe fn project<U>(self, pointer: NonNull<U>) -> Ready<slot::Occupied<'a, U>, true> {
        mem::forget(self.0.into_uninit());
        Ready(unsafe {
            slot::Vacant::new(&mut *pointer.as_ptr().cast::<MaybeUninit<U>>()).assume_init()
        })
    }
}
