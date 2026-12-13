use core::convert::Infallible;
use std::borrow::Cow;

use o3::alloc;

use crate::http::codec::decode::{Parsed, chunks};
use sark_core::http::{
    field::Lower,
    h1::{
        framing,
        head::{Limit, ParseError, response},
    },
    payload::response::{
        Method, Response,
        headers::list::{self, List},
        status,
    },
};

mod head;

pub use head::Head;

type Collected<'field> =
    Response<'field, Vec<u8>, List<'field>, status::Code, Lower<Cow<'field, [u8]>>>;

#[derive(Debug)]
pub enum Error<E> {
    Head(ParseError<E>),
    Framing(framing::Error),
    Chunk(chunks::Error),
    Allocation(alloc::Exhausted),
    IncompleteHead,
    IncompleteBody,
    ForbiddenContent { actual: usize },
}

pub struct Decoder {
    request: Method,
}

impl Decoder {
    pub const fn new(request: Method) -> Self {
        Self { request }
    }

    pub fn scan(&self, buf: &[u8], max: usize) -> Parsed<Head<()>, Infallible> {
        let Some(plan) = response::State::new(buf, self.request, Limit::RESPONSE.with_bytes(max))
            .scan()
            .map_err(Error::Head)?
        else {
            return Ok(None);
        };
        let head = plan.admit().map_err(Error::Framing)?;
        let head = Head::from(head, ());
        Ok(Some(head))
    }

    pub fn collect<'field>(&self, buf: &[u8]) -> Parsed<Head<List<'field>>, list::Error> {
        let Some((head, _)) = self.read(buf)? else {
            return Ok(None);
        };
        Ok(Some(head))
    }

    fn read<'input, 'field>(
        &self,
        buf: &'input [u8],
    ) -> Parsed<(Head<List<'field>>, &'input [u8]), list::Error> {
        let mut fields = List::new();
        let Some((plan, body)) =
            response::Parts::collect(buf, self.request, &mut fields).map_err(Error::Head)?
        else {
            return Ok(None);
        };
        let head = plan.admit().map_err(Error::Framing)?;
        Ok(Some((Head::from(head, fields), body)))
    }

    pub fn decode<'field>(&self, buf: &[u8]) -> Parsed<Collected<'field>, list::Error> {
        let Some((head, body)) = self.read(buf)? else {
            return Ok(None);
        };
        head.body::<false>(body)
    }

    pub fn finish<'field>(&self, buf: &[u8]) -> Result<Collected<'field>, Error<list::Error>> {
        let (head, body) = self.read(buf)?.ok_or(Error::IncompleteHead)?;
        head.body::<true>(body)?.ok_or(Error::IncompleteBody)
    }
}
