use core::{
    convert::Infallible,
    mem::{ManuallyDrop, MaybeUninit},
};
use o3::{
    buffer::{
        resident, segments,
        storage::{self, Shared},
    },
    mem::slot,
};
use sark_core::body::{
    self, Segmented,
    admit::{Buffered, Finished, Length, Open, Plan, Retention, Track},
    credit, flow,
};

pub mod deadline;
pub mod duplex;
pub mod life;
pub mod requests;
pub mod schedule;
pub mod trace;

pub const LIMITS: credit::Limits = credit::Limits::new(16, 4);
pub const CREDIT: credit::Amount = credit::Amount::new(3, segments::Count::ONE);

#[repr(C)]
pub union BodyStorage<'d, C: flow::raw::Codec<'d>> {
    open: ManuallyDrop<flow::raw::Receiver<'d, C, (), Infallible>>,
    finished: ManuallyDrop<flow::raw::Receiver<'d, C, (), Infallible, Finished>>,
    buffered: ManuallyDrop<flow::raw::Receiver<'d, C::Buffer, (), Infallible, Buffered>>,
}

impl<'d, C> BodyStorage<'d, C>
where
    C: flow::raw::Buffer<'d>,
{
    pub fn start<'a, O: credit::Origin>(
        storage: &'a mut MaybeUninit<Self>,
        track: Track<Open>,
        ledger: &credit::raw::Ledger<'_, O>,
    ) -> (
        credit::raw::Loan<slot::Occupied<'a, flow::raw::Receiver<'d, C, (), Infallible>>, O>,
        *mut MaybeUninit<flow::raw::Receiver<'d, C, (), Infallible, Finished>>,
    ) {
        let root = storage.as_mut_ptr();
        let pointer = root.cast::<flow::raw::Receiver<'d, C, (), Infallible>>();
        // SAFETY: this one union owns both complete layouts at their common base.
        let vacant = unsafe { slot::raw::Vacant::new(&mut *pointer.cast()) };
        let owner =
            flow::raw::Receiver::<'d, C, (), Infallible>::start(vacant, Default::default(), track);
        drop(owner.into_uninit());
        // SAFETY: fresh zero-credit input belongs only to this ledger; the old
        // occupied owner has relinquished destruction without moving its value.
        let owner = unsafe { ledger.bind_mut(&mut *pointer).into_slot() };
        (owner, root.cast())
    }
}

impl<'d> BodyStorage<'d, Segmented> {
    pub fn retained(len: usize) -> Result<Track<Open>, body::Error> {
        Plan::new(Retention::Retained, 16, Length::Known(len)).try_open(usize::MAX)
    }

    /// # Safety
    /// The receiver is the fresh empty body returned by BodyStorage::start, with no data loans.
    pub unsafe fn seed<O: credit::Origin, E: credit::Evidence>(
        state: &mut credit::raw::Loan<
            slot::Occupied<'_, flow::raw::Receiver<'d, Segmented, (), Infallible>>,
            O,
        >,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        source: storage::NonEmpty<Shared<resident::State<'d>>>,
    ) -> Result<(), flow::PushError<Option<segments::raw::Data<'d, (), Infallible>>, segments::Error>>
    {
        let root = segments::raw::Header::try_new(segments::Plan {
            segments: 1,
            chains: 0,
        })
        .expect("native metadata");
        let len = source.len().get();
        let mut key = segments::raw::Key::EMPTY;
        // SAFETY: the fresh key owns the sole disjoint partition; no source loan remains.
        unsafe { key.try_insert(root.get(), source) }.expect("native input");
        // SAFETY: the entire nonempty partition is transferred once from this same root.
        let source = unsafe { key.try_take(root.get(), len) }.expect("native payload");
        // SAFETY: the receiver is empty and this input was issued by the supplied root.
        unsafe {
            flow::raw::Receiver::join(
                &mut state.reborrow(),
                ledger,
                event,
                source,
                root.get(),
                LIMITS,
                LIMITS,
            )
        }
    }
}
