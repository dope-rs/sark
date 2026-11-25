use o3::buffer::{resident, segments::{self, Shape}};
use sark_core::body::{
    self,
    admit::{Length, Open, Plan, Retention, Track},
    buffered, credit,
};

pub mod deadline;
pub mod decoders;
pub mod duplex;
pub mod life;
pub mod ready;
pub mod requests;
pub mod schedule;
pub mod trace;

pub const LIMITS: credit::Limits = credit::Limits::new(16, 4);
pub const CREDIT: credit::Amount = credit::Amount::new(3, segments::Count::ONE);

pub fn retained(len: usize) -> Result<Track<Open>, body::Error> {
    Plan::new(Retention::Retained, 16, Length::Known(len)).try_open(usize::MAX)
}

pub fn retain<'d, O: credit::Origin>(
    open: Track<Open>,
    source: resident::Shared<'d>,
    ledger: &mut credit::raw::Ledger<'_, O>,
) -> buffered::State<Shape<resident::Shared<'d>>, O> {
    let mut state = buffered::State::start(open, ledger);
    assert!(matches!(
        state.try_push(ledger, credit::Disabled, Shape::from(source), LIMITS, LIMITS),
        buffered::Push::Accepted
    ));
    state
}

pub fn seed<O: credit::Origin, E: credit::Evidence>(
    state: &mut buffered::State<Shape<resident::Shared<'static>>, O>,
    ledger: &mut credit::raw::Ledger<'_, O>,
    event: E,
) -> buffered::Push<Shape<resident::Shared<'static>>, segments::assembly::Error> {
    state.try_push(
        ledger, event, Shape::from(resident::Shared::from(ready::BYTES)), LIMITS, LIMITS,
    )
}

pub fn discarded(max_body: usize, declared: Option<usize>) -> Result<Track<Open>, body::Error> {
    Plan::new(Retention::Discarded, max_body, Length::from_option(declared))
        .try_open(usize::MAX)
}
