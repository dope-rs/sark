use core::convert::Infallible;
use std::borrow::Cow;

use o3::alloc;

use crate::{
    field::Lower,
    h1::{
        codec::decode::{Parsed, chunks, sealed},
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

type Collected<'field, B = Vec<u8>> =
    Response<'field, B, List<'field>, status::Code, Lower<Cow<'field, str>>>;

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
        let mut source =
            response::State::new(buf, self.request, Limit::RESPONSE.with_bytes(buf.len()));
        let mut parser = source.progress();
        let mut fields = List::new();
        while let Some(field) = parser.read().map_err(Error::Head)? {
            fields
                .try_entry(field)
                .map_err(ParseError::Sink)
                .map_err(Error::Head)?;
        }
        let Some(plan) = parser.parts() else {
            return Ok(None);
        };
        let head = plan.admit().map_err(Error::Framing)?;
        Ok(Some(Head::from(head, fields)))
    }

    pub fn decode<'field>(&self, buf: &[u8]) -> Parsed<Collected<'field>, list::Error> {
        let Some((head, body)) = sealed::read(self, buf)? else {
            return Ok(None);
        };
        head.body::<false>(body)
    }

    pub fn finish<'field>(&self, buf: &[u8]) -> Result<Collected<'field>, Error<list::Error>> {
        let (head, body) = sealed::read(self, buf)?.ok_or(Error::IncompleteHead)?;
        head.body::<true>(body)?.ok_or(Error::IncompleteBody)
    }
}
