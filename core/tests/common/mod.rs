use o3::buffer::storage::Shared;
use core::{
    convert::Infallible,
    mem::{ManuallyDrop, MaybeUninit},
};
use o3::{
    buffer::{
        resident,
        segments,
    },
    mem::slot,
};
use sark_core::body::{
    self, Body, Codec, Segmented,
    admit::{Finished, Length, Open, Plan, Retention, Track},
    credit,
};

pub mod deadline;
pub mod duplex;
pub mod life;
pub mod requests;
pub mod schedule;
pub mod trace;

pub const LIMITS: credit::Limits = credit::Limits::new(16, 4);
pub const CREDIT: credit::Amount = credit::Amount::new(3, segments::Count::ONE);

pub fn retained(len: usize) -> Result<Track<Open>, body::Error> {
    Plan::new(Retention::Retained, 16, Length::Known(len)).try_open(usize::MAX)
}

#[repr(C)]
pub union BodyStorage<'d, C: Codec<'d>> {
    open: ManuallyDrop<Body<'d, C>>,
    finished: ManuallyDrop<Body<'d, C, (), (), Finished>>,
    buffered: ManuallyDrop<Body<'d, C::Buffer, (), (), body::admit::Buffered>>,
}

pub fn start<'a, 'd, C, O: credit::Origin>(
    storage: &'a mut MaybeUninit<BodyStorage<'d, C>>,
    track: Track<Open>,
    ledger: &credit::raw::Ledger<'_, O>,
) -> (
    credit::raw::Loan<slot::Occupied<'a, Body<'d, C>>, O>,
    *mut MaybeUninit<Body<'d, C, (), (), Finished>>,
)
where
    C: Codec<'d, Context = (), Buffer: body::Buffer<'d, Scan = ()>, InitError = Infallible>,
{
    let root = storage.as_mut_ptr();
    let pointer = root.cast::<Body<'d, C>>();
    // SAFETY: this one union owns both complete layouts at their common base.
    let vacant = unsafe { slot::raw::Vacant::new(&mut *pointer.cast()) };
    let owner = match Body::<'d, C>::start(vacant, (), (), track) {
        Ok(owner) => owner,
        Err(never) => match never {},
    };
    drop(owner.into_uninit());
    // SAFETY: fresh zero-credit input belongs only to this ledger; the old
    // occupied owner has relinquished destruction without moving its value.
    let owner = unsafe { ledger.bind_mut(&mut *pointer).into_slot() };
    (owner, root.cast())
}

pub fn seed<O: credit::Origin, E: credit::Evidence>(
    state: &mut credit::raw::Loan<slot::Occupied<'_, Body<'static, Segmented>>, O>,
    ledger: &mut credit::raw::Ledger<'_, O>,
    event: &mut E,
) -> Result<(), body::PushError<Option<segments::raw::Data<'static>>, segments::assembly::Error>> {
    Body::<'_, Segmented>::append(
        &mut state.reborrow(),
        ledger,
        event,
        segments::raw::Data::new(Shared::<resident::State<'_>>::from(b"abc".as_slice())),
        LIMITS,
        LIMITS,
    )
}

pub fn discarded(max_body: usize, declared: Option<usize>) -> Result<Track<Open>, body::Error> {
    Plan::new(
        Retention::Discarded,
        max_body,
        Length::from_option(declared),
    )
    .try_open(usize::MAX)
}
