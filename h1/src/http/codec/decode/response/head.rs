use std::num::NonZero;

use o3::alloc;

use crate::http::codec::decode::{
    chunks,
    response::{Collected, Error, Parsed},
};
use sark_core::http::{
    h1::{
        framing,
        head::{line::Version, response},
    },
    payload::response::{
        Response,
        headers::list::{self, List},
        status,
    },
};

pub struct Head<F> {
    pub version: Version,
    pub status: status::Code,
    pub fields: F,
    pub header_len: NonZero<u32>,
    pub payload: framing::ResponseBody,
    pub control: framing::Control,
}

impl<F> Head<F> {
    pub(super) fn from(head: response::Admitted, fields: F) -> Self {
        Self {
            version: head.version(),
            status: head.status(),
            fields,
            header_len: head.wire_len(),
            payload: head.body(),
            control: head.control(),
        }
    }
}

impl<'field> Head<List<'field>> {
    pub(super) fn body<const EOF: bool>(
        self,
        body: &[u8],
    ) -> Parsed<Collected<'field>, list::Error> {
        match self.payload {
            framing::ResponseBody::Chunked
            | framing::ResponseBody::Empty(framing::Empty::Chunked) => {
                let Some(result) = chunks::Decoder::collect(body).map_err(Error::Chunk)? else {
                    return if EOF {
                        Err(Error::Chunk(chunks::Error::Incomplete))
                    } else {
                        Ok(None)
                    };
                };
                if matches!(self.payload, framing::ResponseBody::Empty(_))
                    && !result.body.is_empty()
                {
                    return Err(Error::ForbiddenContent {
                        actual: result.body.len(),
                    });
                }
                Ok(Some(Response::collected(
                    self.status,
                    self.fields,
                    result.body,
                    result.trailers,
                )))
            }
            framing::ResponseBody::Fixed(len) => {
                let Some(bytes) = body.get(..len) else {
                    return Ok(None);
                };
                self.try_copy(bytes).map(Some).map_err(Error::Allocation)
            }
            framing::ResponseBody::UntilEof => {
                if EOF {
                    self.try_copy(body).map(Some).map_err(Error::Allocation)
                } else {
                    Ok(None)
                }
            }
            framing::ResponseBody::Empty(framing::Empty::UntilEof) if !EOF => Ok(None),
            framing::ResponseBody::Empty(framing::Empty::Fixed | framing::Empty::UntilEof)
                if EOF && !body.is_empty() =>
            {
                Err(Error::ForbiddenContent { actual: body.len() })
            }
            framing::ResponseBody::None
            | framing::ResponseBody::Empty(framing::Empty::Fixed | framing::Empty::UntilEof) => {
                Ok(Some(Response::collected(
                    self.status,
                    self.fields,
                    Vec::new(),
                    List::new(),
                )))
            }
        }
    }

    fn try_copy(self, body: &[u8]) -> Result<Collected<'field>, alloc::Exhausted> {
        let body = alloc::Global.try_copy(body)?.into_vec();
        Ok(Response::collected(
            self.status,
            self.fields,
            body,
            List::new(),
        ))
    }
}
