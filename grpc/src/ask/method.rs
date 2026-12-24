use sark::{reply, request};
use std::marker;

/// a method of a service: what it is asked and answers, who reads the one and writes the other
pub struct Method<I, O, R = crate::Any, W = crate::Any> {
    pub path: &'static str,
    asks: marker::PhantomData<fn(I, R)>,
    says: marker::PhantomData<fn() -> (O, W)>,
}

impl<I, O, R, W> Method<I, O, R, W> {
    pub const fn serves<T: crate::Reply<M, W, Message = O>, M>(&self) {}

    pub const fn new(path: &'static str) -> Self {
        Self {
            path,
            asks: marker::PhantomData,
            says: marker::PhantomData,
        }
    }

    #[inline(always)]
    pub fn take(
        &self,
        call: crate::Call,
        request: &request::Request<'_>,
    ) -> Result<I, crate::Status>
    where
        I: crate::Input<R>,
    {
        I::take(call, request)
    }

    #[inline(always)]
    pub fn send<T, M, C, H>(&self, reply: T, out: reply::Out<'_, C, H>) -> reply::Sent
    where
        T: crate::Reply<M, W, Message = O>,
        C: reply::Carrier,
        H: reply::Headers,
    {
        reply.send(out)
    }
}
