use dope_manifold::desk;
use std::{convert, marker};

pub struct Pool<Q, W = crate::H1>(marker::PhantomData<(Q, W)>);

impl<Q: crate::Request<W>, W: crate::Wire> desk::Pool for Pool<Q, W> {
    type Query = Q;
    type Reply = crate::Info;
    type Fault = crate::Miss;
    type Pin = convert::Infallible;
    type Own = crate::Own;
    const DEPTH: usize = W::DEPTH;
    const ENDLESS: bool = false;
    const MOST: u32 = u32::MAX;
    const UP: usize = 0;
    const RETRY: desk::Retry = Q::RETRY;
    const WARM: bool = Q::WARM;
    const LEAN: bool = W::LEAN;

    fn sent(fault: crate::Miss) -> crate::Miss {
        let (crate::Miss::Unsent(why) | crate::Miss::Open(why)) = fault;
        crate::Miss::Open(why)
    }
}
