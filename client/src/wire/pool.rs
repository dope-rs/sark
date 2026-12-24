use dope_manifold::desk;
use std::{convert, marker};

pub struct Pool<Q>(marker::PhantomData<Q>);

impl<Q: crate::Request> desk::Pool for Pool<Q> {
    type Query = Q;
    type Reply = crate::Info;
    type Fault = crate::Miss;
    type Pin = convert::Infallible;
    type Own = crate::Own;
    const DEPTH: usize = 1;
    const ENDLESS: bool = false;
    const MOST: u32 = u32::MAX;
    const UP: usize = 0;
    const RETRY: desk::Retry = Q::RETRY;
    const WARM: bool = Q::WARM;

    fn sent(fault: crate::Miss) -> crate::Miss {
        let (crate::Miss::Unsent(why) | crate::Miss::Open(why)) = fault;
        crate::Miss::Open(why)
    }
}
