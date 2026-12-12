use crate::{
    frame::Plan,
    server::{Error, Response, Single},
};

pub trait Budget: Copy + Into<usize> {
    type Output<'a>: From<Single<'a, Self>>;
    fn for_payload(payload: usize) -> Result<Self, Error>;
}

impl Budget for usize {
    type Output<'a> = Response<'a>;

    fn for_payload(_: usize) -> Result<Self, Error> {
        Ok(0)
    }
}

impl Budget for Plan {
    type Output<'a> = Single<'a>;

    fn for_payload(payload: usize) -> Result<Self, Error> {
        Ok(Self::new(0x2, true, payload, false)?)
    }
}
