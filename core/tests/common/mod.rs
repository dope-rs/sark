use core::convert::Infallible;
use o3::{
    alloc,
    buffer::{
        pool, resident, segments,
        storage::{self, Shared},
    },
};
use sark_core::body::{
    self, Segmented,
    admit::{self, Length, Plan, Retention},
    credit, flow,
};

pub mod deadline;
pub mod duplex;
pub mod http;
pub mod json;
pub mod life;
pub mod requests;
pub mod schedule;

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

impl Trace {
    pub fn released(&self, kind: credit::Disposition) {
        let release = credit::Mutation::Released {
            credit: CREDIT,
            disposition: kind,
        };
        assert!(self.changes == [credit::Mutation::Reserved(CREDIT), release]);
    }
}

pub struct Released<'a> {
    pub pool: &'a pool::Pool,
    pub available: Option<usize>,
}

impl credit::Evidence for Released<'_> {
    type Change = credit::Mutation;

    fn record(&mut self, change: Self::Change) {
        if matches!(change, credit::Mutation::Released { .. }) {
            self.available = Some(self.pool.available());
        }
    }
}

type Body<'d, C> = flow::Receiver<'d, C, (), Infallible>;
type Joined<'d, C> = Result<
    usize,
    flow::PushError<
        Option<segments::raw::Data<'d, (), Infallible>>,
        <C as flow::Buffer<'d>>::JoinError,
    >,
>;
type Inputs<'d, const N: usize> = [Option<storage::NonEmpty<Shared<resident::State<'d>>>>; N];
type Seeded<'d, O, const N: usize> = (
    credit::Loan<Body<'d, Segmented>, O>,
    Result<[Joined<'d, Segmented>; N], alloc::Error>,
);

pub struct Ingress;

impl Ingress {
    const LIMITS: credit::Limits = credit::Limits::new(16, 4);

    pub fn try_track(
        mode: Retention,
        len: usize,
    ) -> Result<admit::Track<admit::Finished>, body::Error> {
        Plan::new(mode, len, Length::Known(len)).try_admit(len, len)
    }

    pub fn try_three<'d, O: credit::Origin>(
        declared: usize,
        ledger: &mut credit::Ledger<'_, O>,
        event: &mut impl credit::Evidence,
        source: storage::NonEmpty<Shared<resident::State<'d>>>,
    ) -> Result<credit::Loan<Body<'d, Segmented>, O>, body::Error> {
        let (body, result) = Self::try_retained(declared, ledger, event, [Some(source)])?;
        assert!(matches!(result, Ok([Ok(3)])));
        Ok(body)
    }

    pub fn try_seed<
        'd,
        C: flow::Buffer<'d>,
        O: credit::Origin,
        E: credit::Evidence,
        const N: usize,
    >(
        mut loan: credit::Loan<&mut Body<'d, C>, O>,
        ledger: &mut credit::Ledger<'_, O>,
        event: &mut E,
        inputs: Inputs<'d, N>,
    ) -> Result<[Joined<'d, C>; N], alloc::Error> {
        let root = segments::raw::Header::try_new(segments::Plan {
            segments: 1,
            chains: 0,
        })?;
        Ok(inputs.map(|source| {
            flow::Receiver::join(
                &mut loan,
                ledger,
                event,
                source.map(Into::into),
                &root,
                Self::LIMITS,
                Self::LIMITS,
            )
        }))
    }

    pub fn try_retained<'d, O: credit::Origin, E: credit::Evidence, const N: usize>(
        len: usize,
        ledger: &mut credit::Ledger<'_, O>,
        event: &mut E,
        inputs: Inputs<'d, N>,
    ) -> Result<Seeded<'d, O, N>, body::Error> {
        let track = Plan::new(Retention::Retained, 16, Length::Known(len)).try_open(usize::MAX)?;
        let mut body = ledger.start(track);
        let result = Self::try_seed(body.borrow(), ledger, event, inputs);
        Ok((body, result))
    }
}
