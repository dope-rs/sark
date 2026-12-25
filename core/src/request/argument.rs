use crate::{head, request};

/// a page argument taken from the request and the fields it asked for
pub trait Argument<'a, M = ()>: head::Fields<'a> + Sized {
    const BODY: Option<request::Media> = None;
    /// it reads the body itself as it comes
    const READS: bool = false;
    /// it writes the answer itself, as one part of a message may
    const WRITES: bool = false;
    const PIPES: bool = false;

    fn take(request: &request::Request<'a>, slots: Self::Slots) -> Result<Self, crate::Refusal>;
}

impl<'a, T> Argument<'a> for Result<T, request::Wrong>
where
    T: head::Fields<'a, Slots = <T as request::Pairs<'a>>::Slots> + request::Pairs<'a>,
{
    fn take(_: &request::Request<'a>, slots: Self::Slots) -> Result<Self, crate::Refusal> {
        Ok(<T as request::Pairs<'a>>::take(slots))
    }
}

impl<'a> Argument<'a> for request::Body<'a> {
    const BODY: Option<request::Media> = Some(request::Media::Any);

    fn take(request: &request::Request<'a>, (): ()) -> Result<Self, crate::Refusal> {
        Ok(request.body)
    }
}

impl<'a> Argument<'a> for head::Lines<'a> {
    fn take(request: &request::Request<'a>, (): ()) -> Result<Self, crate::Refusal> {
        Ok(request.head.lines)
    }
}
