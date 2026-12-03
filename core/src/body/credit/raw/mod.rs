use core::{
    mem::{ManuallyDrop, MaybeUninit, align_of, offset_of, size_of},
    ops::Deref,
    ptr::{self, NonNull},
};

use o3::{
    base::{cell::region, marker::ThreadBound},
    buffer::segments,
    mem::slot,
};

use crate::body::{
    self, admit,
    credit::{self, Amount, Origin},
    flow,
};

mod bind;

pub struct Loan<T, O: Origin> {
    pub(crate) value: T,
    pub(in crate::body) origin: O,
}

/// Persisted credit whose issuing account remains in its exclusive carrier owner.
#[derive(Clone, Copy, Debug)]
pub struct Stored {
    _private: (),
}

impl Stored {
    pub(in crate::body) const fn new() -> Self {
        Self { _private: () }
    }
}

/// One carrier's persistent account, kept beside all of its charged body states.
pub struct Account {
    retained: Amount,
    _thread: ThreadBound,
}

impl Account {
    pub const fn new() -> Self {
        Self {
            retained: Amount::new(0, segments::Count::EMPTY),
            _thread: ThreadBound::NEW,
        }
    }

    pub const fn retained(&self) -> Amount {
        self.retained
    }

    /// Lends this exact account under an identity that cannot escape this operation.
    pub fn scope<R>(
        &mut self,
        run: impl for<'id> FnOnce(Ledger<'_, region::Identity<'id>>) -> R,
    ) -> R {
        region::Token::scope(|token| {
            run(Ledger {
                retained: &mut self.retained,
                origin: token.proof(),
            })
        })
    }
}

impl Default for Account {
    fn default() -> Self {
        Self::new()
    }
}

pub struct Ledger<'a, O: Origin> {
    retained: &'a mut Amount,
    origin: O,
}

impl<O: Origin> Ledger<'_, O> {
    pub const fn retained(&self) -> Amount {
        *self.retained
    }

    /// Restores the exact carrier's persisted owner under this account's identity.
    /// # Safety
    /// The value must remain in this exact account carrier since acquisition.
    pub unsafe fn bind<T: Bind<Origin = Stored>>(&self, value: T) -> T::Bound<O> {
        // SAFETY: the carrier proves exact persistent custody of this account and value.
        unsafe { value.bind(self.origin) }
    }

    /// Lends a persisted owner under this account's identity.
    /// # Safety
    /// This exact account carrier must own the value throughout its charged lifetime.
    pub unsafe fn bind_mut<'a, T>(&self, value: &'a mut T) -> Loan<&'a mut T, O> {
        Loan {
            value,
            origin: self.origin,
        }
    }

    /// Returns an operation-bound owner to its exact persistent carrier.
    /// # Safety
    /// The result must remain in this exact account carrier until it is rebound.
    pub unsafe fn store<T: Bind<Origin = O>>(&self, value: T) -> T::Bound<Stored> {
        // SAFETY: the caller preserves this account's exclusive persistent custody.
        unsafe { value.bind(Stored::new()) }
    }

    pub(crate) fn admit<E: credit::Evidence>(&mut self, amount: Amount, event: &mut E) {
        self.retained.retire(amount);
        amount.released(event, credit::Disposition::Admitted);
    }

    pub(in crate::body) fn amount(&mut self) -> &mut Amount {
        self.retained
    }
}

impl<'a, T, O: Origin> Loan<&'a mut T, O> {
    pub fn as_mut_ptr(&mut self) -> NonNull<T> {
        NonNull::from(&mut *self.value)
    }

    pub fn reborrow(&mut self) -> Loan<&mut T, O> {
        Loan {
            value: &mut *self.value,
            origin: self.origin,
        }
    }

    /// # Safety
    /// The consumed loan must authenticate this exact unchanged selected owner.
    pub unsafe fn project<U>(self, pointer: NonNull<U>) -> Loan<&'a mut U, O> {
        Loan {
            value: unsafe { &mut *pointer.as_ptr() },
            origin: self.origin,
        }
    }

    /// # Safety
    /// Retire this exact field's parent destructor before transferring its sole custody.
    pub unsafe fn into_slot(self) -> Loan<slot::Occupied<'a, T>, O> {
        let pointer = ptr::from_mut(self.value);
        Loan {
            value: unsafe {
                slot::raw::Vacant::new(&mut *pointer.cast::<MaybeUninit<T>>()).assume_init()
            },
            origin: self.origin,
        }
    }
}

impl<'a, T, O: Origin> Loan<slot::Occupied<'a, T>, O> {
    pub fn release(self) -> credit::Release<O>
    where
        T: body::Release,
    {
        let Self { value, origin } = self;
        let amount = value.amount();
        drop(value);
        credit::Release::new(amount, origin)
    }

    pub fn reborrow(&mut self) -> Loan<&mut T, O> {
        Loan {
            value: self.value.get_mut(),
            origin: self.origin,
        }
    }

    pub fn into_uninit(self) -> Loan<slot::raw::Vacant<'a, T>, O> {
        Loan {
            value: self.value.into_uninit(),
            origin: self.origin,
        }
    }

    pub fn as_mut_ptr(&mut self) -> NonNull<T> {
        NonNull::from(self.value.get_mut())
    }

    /// # Safety
    /// The issuing root retains every other live field until it is consumed or
    /// recombined with this exact selected field. No parent destructor remains active.
    pub unsafe fn project<U>(self, pointer: NonNull<U>) -> Loan<slot::Occupied<'a, U>, O> {
        unsafe { self.into_uninit().project(pointer) }
    }

    /// # Safety
    /// The pointer selects vacant backing in this root; its live fields retain
    /// their sole owners and no parent destructor remains active.
    pub unsafe fn vacate<U>(
        self,
        pointer: NonNull<MaybeUninit<U>>,
    ) -> Loan<slot::raw::Vacant<'a, U>, O> {
        let backing = self.into_uninit();
        Loan {
            value: slot::raw::Vacant::new(unsafe { &mut *pointer.as_ptr() }),
            origin: backing.origin,
        }
    }
}

impl<'a, T, O: Origin> Loan<slot::raw::Vacant<'a, T>, O> {
    pub fn as_mut_ptr(&mut self) -> NonNull<MaybeUninit<T>> {
        NonNull::from(self.value.get_mut())
    }

    pub fn reborrow(&mut self) -> Loan<&mut MaybeUninit<T>, O> {
        Loan {
            value: self.value.get_mut(),
            origin: self.origin,
        }
    }

    /// # Safety
    /// This original backing contains one valid T whose sole destruction is transferred here.
    pub unsafe fn assume_init(self) -> Loan<slot::Occupied<'a, T>, O> {
        Loan {
            value: unsafe { self.value.assume_init() },
            origin: self.origin,
        }
    }

    /// # Safety
    /// The pointer selects an initialized field in this exact exclusive backing.
    /// Its issuing root retains every other live field until consumed or recombined.
    pub unsafe fn project<U>(self, pointer: NonNull<U>) -> Loan<slot::Occupied<'a, U>, O> {
        Loan {
            value: unsafe {
                slot::raw::Vacant::new(&mut *pointer.as_ptr().cast::<MaybeUninit<U>>())
                    .assume_init()
            },
            origin: self.origin,
        }
    }
}

impl<'a, T, O: Origin> Loan<&'a mut MaybeUninit<T>, O> {
    pub fn into_vacant(self) -> Loan<slot::raw::Vacant<'a, T>, O> {
        Loan {
            value: slot::raw::Vacant::new(self.value),
            origin: self.origin,
        }
    }
}

/// An exclusively owned body state whose origin can be rebound by its carrier.
/// # Safety
/// Preserve all owners and obligations; replace only the invariant zero-sized proof.
pub unsafe trait Bind {
    type Origin: Origin;
    type Bound<O: Origin>;

    /// # Safety
    /// The new origin names this value's exact issuing account. Persisted values
    /// may only return to the same carrier that owns that account.
    unsafe fn bind<O: Origin>(self, origin: O) -> Self::Bound<O>;
}

const _: () = {
    assert!(size_of::<Stored>() == 0);
    assert!(size_of::<Account>() == size_of::<Amount>());
    assert!(size_of::<Ledger<'static, region::Identity<'static>>>() == size_of::<&mut Amount>());
    assert!(size_of::<Loan<&'static mut (), region::Identity<'static>>>() == size_of::<&mut ()>());
};

impl<T: Deref, O: Origin> Deref for Loan<T, O> {
    type Target = T::Target;

    fn deref(&self) -> &Self::Target {
        self.value.deref()
    }
}

impl<'a, 'd, I: Copy, R: Copy, C: flow::raw::Buffer<'d>, O: Origin>
    Loan<slot::Occupied<'a, flow::raw::Receiver<'d, C, I, R, admit::Buffered>>, O>
{
    pub fn admit<E: credit::Evidence>(
        self,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
    ) -> slot::Occupied<
        'a,
        flow::raw::Receiver<'d, C, I, R, admit::Buffered, <C as flow::raw::Buffer<'d>>::Parts>,
    > {
        const {
            assert!(
                size_of::<
                    flow::raw::Receiver<
                        'd,
                        C,
                        I,
                        R,
                        admit::Buffered,
                        <C as flow::raw::Buffer<'d>>::Parts,
                    >,
                >() <= size_of::<flow::raw::Receiver<'d, C, I, R, admit::Buffered>>()
            );
            assert!(
                align_of::<
                    flow::raw::Receiver<
                        'd,
                        C,
                        I,
                        R,
                        admit::Buffered,
                        <C as flow::raw::Buffer<'d>>::Parts,
                    >,
                >() <= align_of::<flow::raw::Receiver<'d, C, I, R, admit::Buffered>>()
            );
            assert!(
                offset_of!(
                    flow::raw::Receiver<
                        'd,
                        C,
                        I,
                        R,
                        admit::Buffered,
                        <C as flow::raw::Buffer<'d>>::Parts,
                    >,
                    source
                ) == offset_of!(flow::raw::Receiver<'d, C, I, R, admit::Buffered>, source)
            );
            assert!(
                offset_of!(
                    flow::raw::Receiver<
                        'd,
                        C,
                        I,
                        R,
                        admit::Buffered,
                        <C as flow::raw::Buffer<'d>>::Parts,
                    >,
                    length
                ) == offset_of!(flow::raw::Receiver<'d, C, I, R, admit::Buffered>, length)
            );
            assert!(
                offset_of!(
                    flow::raw::Receiver<
                        'd,
                        C,
                        I,
                        R,
                        admit::Buffered,
                        <C as flow::raw::Buffer<'d>>::Parts,
                    >,
                    scan
                ) == offset_of!(flow::raw::Receiver<'d, C, I, R, admit::Buffered>, scan)
            );
        }
        let Loan { value, .. } = self;
        let mut vacant = ManuallyDrop::new(value.into_uninit());
        let pointer = vacant.get_mut().as_mut_ptr();
        // SAFETY: this consumed body retains its initialized fields at their original addresses.
        let credit = unsafe { ptr::read(ptr::addr_of!((*pointer).account)) };
        let parts = C::from_credit(&credit);
        ledger.admit(credit.into(), event);
        let output = pointer.cast::<flow::raw::Receiver<
            'd,
            C,
            I,
            R,
            admit::Buffered,
            <C as flow::raw::Buffer<'d>>::Parts,
        >>();
        // SAFETY: the admitted layouts share their unchanged prefix and this field is unpublished.
        unsafe { ptr::addr_of_mut!((*output).account).write(parts) };
        // SAFETY: the same slot owns the complete admitted destination and every field is initialized.
        unsafe {
            slot::raw::Vacant::new(&mut *output.cast::<MaybeUninit<
                flow::raw::Receiver<
                    'd,
                    C,
                    I,
                    R,
                    admit::Buffered,
                    <C as flow::raw::Buffer<'d>>::Parts,
                >,
            >>())
            .assume_init()
        }
    }
}
