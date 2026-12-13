use o3::buffer::{segments, write};
pub mod branches;
pub mod fields;
pub mod retained;
pub mod stacks;
pub mod terminal;
pub mod ws;

use core::{cell::Cell, convert::Infallible, marker::PhantomData};

use sark_fiber::{
    driver::route::{Identity, KeyTag},
    sark_http::payload::response::status::Code,
};

use crate::common::support::Fixed;

#[sark_fiber::request]
pub struct Request {
    #[path]
    req: usize,
}

#[sark_fiber::handler]
pub(crate) fn show<'d>(request: Request) -> Fixed<'d> {
    Fixed::new(
        if request.req == 0 {
            Code::NOT_FOUND
        } else {
            Code::OK
        },
        b"ok",
    )
}

#[sark_fiber::request]
pub struct Connect {}

pub struct DuplexState<C: Identity, const N: usize>(PhantomData<C>);

pub const DUPLEX_STATE: DuplexState<KeyTag<0>, 1> = DuplexState(PhantomData);

#[sark_fiber::duplex]
pub(crate) fn first_duplex<C: Identity, const N: usize>(
    _: Connect,
    _: &DuplexState<C, N>,
) -> Session<'_, C> {
    Session([], PhantomData)
}

#[sark_fiber::duplex]
pub(crate) fn second_duplex<C, const N: usize>(
    _: Connect,
    _: &DuplexState<C, N>,
) -> Session<'_, KeyTag<1>>
where
    C: Identity,
{
    Session([], PhantomData)
}

sark_fiber::define_route! {
    pub(crate) SingleDuplexApplication<C: Identity, const N: usize>: DuplexState<C, N> => {
        CONNECT "*" => first_duplex,
        CONNECT("sark-echo") "/duplex" => first_duplex,
    }
}

sark_fiber::define_route! {
    pub(crate) MultiDuplexApplication<C, const N: usize>: DuplexState<C, N>
    where C: Identity
    => {
        CONNECT "*" => first_duplex,
        CONNECT("sark-echo") "/duplex" => second_duplex,
    }
}

use sark_fiber::sark_core::duplex;

pub struct Session<'a, ID, const N: usize = 0>(
    [(&'a Cell<usize>, &'a [u8]); N],
    PhantomData<fn() -> ID>,
);

impl<'d, ID, const N: usize> duplex::Session<'d> for Session<'_, ID, N> {
    fn receive(
        &mut self,
        _: segments::raw::Data<'d, (), Infallible>,
        _: write::raw::Slice<'_, &mut usize>,
        _: &mut Vec<u8>,
        _: &mut Option<segments::raw::Data<'d, (), Infallible>>,
    ) -> duplex::Directive {
        unreachable!("receive")
    }

    fn finish(
        &mut self,
        _: write::raw::Slice<'_, &mut usize>,
        _: &mut Vec<u8>,
        _: &mut Option<segments::raw::Data<'d, (), Infallible>>,
    ) -> duplex::Directive {
        duplex::Directive::FinishOutput
    }

    fn activate(
        &mut self,
        _: write::raw::Slice<'_, &mut usize>,
        _: &mut Vec<u8>,
        _: &mut Option<segments::raw::Data<'d, (), Infallible>>,
    ) -> duplex::Directive {
        for (seen, bytes) in &self.0 {
            seen.set(bytes.len());
        }
        duplex::Directive::Wait
    }
}
