use crate::{body, decode::{request, state}};

#[derive(Debug)]
pub enum Sync {}
#[derive(Debug)]
pub enum Task {}
#[derive(Debug)]
pub enum Duplex {}
#[derive(Debug)]
pub enum Unsupported {}
#[derive(Debug)]
pub enum Mixed {}

/// Application-wide execution shape of selected routes.
pub trait Set {}

impl Set for Sync {}
impl Set for Task {}
impl Set for Duplex {}
impl Set for Unsupported {}
impl Set for Mixed {}

impl Kind for Sync {
    type Open<F: state::Set, B: body::Policy> = F::SyncOpen<B>;
    type Finished<F: state::Set, B: body::Policy> = F::SyncFinished<B>;
}

impl Kind for Task {
    type Open<F: state::Set, B: body::Policy> = F::TaskOpen;
    type Finished<F: state::Set, B: body::Policy> = F::TaskFinished;
}

impl Kind for Duplex {
    type Open<F: state::Set, B: body::Policy> = F::DuplexOpen;
    type Finished<F: state::Set, B: body::Policy> = F::DuplexFinished;
}

impl Kind for Unsupported {
    type Open<F: state::Set, B: body::Policy> = F::UnsupportedOpen;
    type Finished<F: state::Set, B: body::Policy> = F::UnsupportedFinished;
}

/// Terminal consumer for a route family proven to have one execution kind.
pub trait Fold<'d, P: request::Prepared<'d>, F: state::Set, K: Kind>: Sized {
    type Output;

    fn open<S: state::Slot<'d, P, Kind = K>>(self, slot: S, body: K::Open<F, S::Body>) -> Self::Output;

    fn finished<S: state::Slot<'d, P, Kind = K>>(self, slot: S, body: K::Finished<F, S::Body>) -> Self::Output;
}

/// Uniform execution selected without a runtime execution tag.
#[doc(hidden)]
pub trait Kind: Set + Sized {
    type Open<F: state::Set, B: body::Policy>;
    type Finished<F: state::Set, B: body::Policy>;
}
