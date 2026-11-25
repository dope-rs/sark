use o3::{buffer::{resident, segments::{self, Shape}}, mem::Rejected};

use crate::{body::{self, admit, buffered, credit}, manifold::stream::Boundary};

pub mod raw;

pub trait Data<'d>: Sized {
    type Storage: buffered::Store<'d, Output = Shape<resident::Shared<'d>>>;
    type Error;

    fn len(&self) -> usize;
    fn count(&self) -> segments::Count;
    fn slices(&self) -> impl Iterator<Item = &[u8]>;
    fn into_output(self) -> <Self::Storage as buffered::Store<'d>>::Output;
    fn try_retain(self, storage: &mut Option<Self::Storage>) -> Result<(), Rejected<Self, Self::Error>>;
}

impl<'d> Data<'d> for Shape<resident::Shared<'d>> {
    type Storage = Self;
    type Error = segments::assembly::Error;

    fn len(&self) -> usize { self.len() }
    fn count(&self) -> segments::Count { segments::Shape::count(self) }
    fn slices(&self) -> impl Iterator<Item = &[u8]> { self.segments() }
    fn into_output(self) -> Self { self }
    fn try_retain(self, storage: &mut Option<Self>) -> Result<(), Rejected<Self, Self::Error>> {
        buffered::try_retain(self, storage)
    }
}

pub struct Scalar {
    track: admit::Track<Boundary>,
    value: body::AsciiU64,
}

#[derive(Debug)]
pub enum FinishError {
    Body(body::Error),
    Release { body: body::Error, release: credit::Error },
}
