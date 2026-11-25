use o3::{
    buffer::{resident, segments},
    mem,
};
use sark_http::request::body;

pub fn try_retain<'d>(
    input: segments::Shape<resident::Shared<'d>>,
    storage: &mut Option<segments::Shape<resident::Shared<'d>>>,
) -> Result<(), mem::Rejected<segments::Shape<resident::Shared<'d>>, segments::assembly::Error>> {
    let Some(body) = storage else {
        *storage = Some(input);
        return Ok(());
    };
    body.try_append(input)
}

/// A retained backing converted without copying or changing its owner lifetime.
pub trait Store<'d>: Sized {
    type Output: body::Source<'d>;

    fn finish(storage: Option<Self>) -> Self::Output;
}

impl<'d> Store<'d> for segments::Shape<resident::Shared<'d>> {
    type Output = Self;

    fn finish(storage: Option<Self>) -> Self {
        match storage {
            Some(storage) => storage,
            None => Self::Empty,
        }
    }
}

impl<'d> Store<'d> for segments::Chain<resident::Shared<'d>> {
    type Output = segments::Shape<resident::Shared<'d>>;

    fn finish(storage: Option<Self>) -> Self::Output {
        match storage {
            Some(storage) => storage.into(),
            None => segments::Shape::Empty,
        }
    }
}

impl<'d> Store<'d> for &[u8] {
    type Output = Self;

    fn finish(storage: Option<Self>) -> Self {
        match storage {
            Some(storage) => storage,
            None => &[],
        }
    }
}

impl<'d> Store<'d> for () {
    type Output = segments::Shape<resident::Shared<'d>>;

    fn finish(_: Option<Self>) -> Self::Output {
        segments::Shape::Empty
    }
}
