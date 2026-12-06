use core::{
    convert::Infallible,
    mem::{ManuallyDrop, MaybeUninit},
};
use o3::{
    alloc,
    base::Either,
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

pub const LIMITS: credit::Limits = credit::Limits::new(16, 4);
pub const CREDIT: credit::Amount = credit::Amount::new(3, segments::Count::ONE);

#[derive(Default)]
pub struct Trace {
    pub changes: Vec<credit::Mutation>,
}

impl credit::Evidence for Trace {
    type Change = credit::Mutation;

    fn record(&mut self, change: credit::Mutation) {
        self.changes.push(change);
    }
}

#[repr(C)]
pub union BodyStorage<'d, C: flow::raw::Codec<'d>> {
    open: ManuallyDrop<flow::raw::Receiver<'d, C, (), Infallible>>,
    finished: ManuallyDrop<flow::raw::Receiver<'d, C, (), Infallible, Finished>>,
    buffered: ManuallyDrop<flow::raw::Receiver<'d, C::Buffer, (), Infallible, Buffered>>,
}

type BodyLoan<'a, 'd, C, O> =
    credit::raw::Loan<slot::Occupied<'a, flow::raw::Receiver<'d, C, (), Infallible>>, O>;
type SeedError<'d> = Either<
    alloc::Error,
    flow::PushError<Option<segments::raw::Data<'d, (), Infallible>>, segments::Error>,
>;

impl<'d, C> BodyStorage<'d, C>
where
    C: flow::raw::Buffer<'d>,
{
    pub fn start<'a, O: credit::Origin>(
        storage: &'a mut MaybeUninit<Self>,
        track: Track<Open>,
        ledger: &credit::raw::Ledger<'_, O>,
    ) -> BodyLoan<'a, 'd, C, O> {
        let pointer = storage
            .as_mut_ptr()
            .cast::<flow::raw::Receiver<'d, C, (), Infallible>>();
        // SAFETY: this one union owns both complete layouts at their common base.
        let vacant = unsafe { slot::raw::Vacant::new(&mut *pointer.cast()) };
        let owner =
            flow::raw::Receiver::<'d, C, (), Infallible>::start(vacant, Default::default(), track);
        owner.into_uninit();
        // SAFETY: fresh zero-credit input belongs only to this ledger; the old
        // occupied owner has relinquished destruction without moving its value.
        unsafe { ledger.bind_mut(&mut *pointer).into_slot() }
    }
}

impl<'d> BodyStorage<'d, Segmented> {
    pub fn retained(len: usize) -> Result<Track<Open>, body::Error> {
        Plan::new(Retention::Retained, 16, Length::Known(len)).try_open(usize::MAX)
    }

    /// # Safety
    /// The receiver is the fresh empty body returned by BodyStorage::start, with no data loans.
    pub unsafe fn seed<O: credit::Origin, E: credit::Evidence>(
        state: &mut BodyLoan<'_, 'd, Segmented, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        source: storage::NonEmpty<Shared<resident::State<'d>>>,
    ) -> Result<(), SeedError<'d>> {
        let root = segments::raw::Header::try_new(segments::Plan {
            segments: 1,
            chains: 0,
        })
        .map_err(Either::Left)?;
        // SAFETY: the receiver is empty and this contiguous owner has no foreign metadata key.
        unsafe {
            flow::raw::Receiver::join(
                &mut state.reborrow(),
                ledger,
                event,
                Some(source.into()),
                root.get(),
                LIMITS,
                LIMITS,
            )
        }
        .map_err(Either::Right)
    }
}
