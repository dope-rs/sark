use std::{
    num::NonZero,
    pin::Pin,
    task::{Poll, ready},
};

use dope::{
    core::io::{fs, transfer},
    manifold::file::read,
};
use dope_fiber::{
    file::Operation,
    task::{self, context},
};
use o3::buffer::{resident, storage, storage::Shared};
use sark_core::http::{
    field,
    payload::response::{
        dispatch::{Polled, Source, Transaction, chunk::Chunk},
        headers::Application,
        status::Code,
    },
};

use crate::files::{CHUNK, CHUNK_BYTES, Error};

pub struct Method<const HEAD: bool>;

pub trait Mode<'p, 'd> {
    type Body: Source;

    fn prepare(
        file: fs::File,
        length: fs::Len,
        port: &'p read::Port<'d>,
        budget: resident::Budget<'d>,
    ) -> Result<Option<Self::Body>, Error>;

    fn memory(data: Shared<resident::State<'d>>, length: fs::Len) -> Option<Self::Body>;

    fn emit<'req, R: Copy + 'd, W: Transaction<'req, 'd, Self::Body, R, Polled<true>>>(
        body: Option<Self::Body>,
        status: Code,
        fields: impl field::Source<Application>,
        writer: W,
    ) -> W::Done {
        writer.stream::<Code>(status, fields, body)
    }
}

pub struct Head(NonZero<u64>);

impl Source for Head {
    fn length(&self) -> u64 {
        self.0.get()
    }
}

impl<'p, 'd> Mode<'p, 'd> for Method<true> {
    type Body = Head;

    fn prepare(
        _: fs::File,
        length: fs::Len,
        _: &'p read::Port<'d>,
        _: resident::Budget<'d>,
    ) -> Result<Option<Head>, Error> {
        Ok(Self::memory(Shared::new(), length))
    }

    fn memory(_: Shared<resident::State<'d>>, length: fs::Len) -> Option<Self::Body> {
        NonZero::new(fs::Offset::from(length).get()).map(Head)
    }
}

type Read<'d> = fs::ReadRequest<fs::Release<storage::Owned<resident::Budget<'d>>>>;

pub struct Body<'p, 'd> {
    input: Input<'p, 'd>,
}

enum Input<'p, 'd> {
    Read(Reading<'p, 'd>),
    Memory {
        data: Option<Chunk<'d>>,
        length: usize,
    },
}

struct Reading<'p, 'd> {
    port: &'p read::Port<'d>,
    budget: resident::Budget<'d>,
    end: fs::Offset,
    read: Option<Operation<'p, 'd, Read<'d>>>,
}

impl<'p, 'd: 'p> Mode<'p, 'd> for Method<false> {
    type Body = Body<'p, 'd>;

    fn prepare(
        file: fs::File,
        length: fs::Len,
        port: &'p read::Port<'d>,
        budget: resident::Budget<'d>,
    ) -> Result<Option<Self::Body>, Error> {
        let end = fs::Offset::from(length);
        let start = fs::Offset::fixed::<0>();
        if end == start {
            return Ok(None);
        }
        let read = Some(Operation::new(
            port,
            Reading::try_read(&budget, file, start)?,
        ));
        Ok(Some(Body {
            input: Input::Read(Reading {
                port,
                budget,
                end,
                read,
            }),
        }))
    }

    fn memory(data: Shared<resident::State<'d>>, _: fs::Len) -> Option<Self::Body> {
        Chunk::try_new(data).ok().map(Body::from)
    }

    fn emit<'req, R: Copy + 'd, W: Transaction<'req, 'd, Self::Body, R, Polled<true>>>(
        body: Option<Self::Body>,
        status: Code,
        fields: impl field::Source<Application>,
        writer: W,
    ) -> W::Done {
        if !W::RESIDENT {
            return writer.stream::<Code>(status, fields, body);
        }
        match body {
            Some(Body {
                input: Input::Memory {
                    data: Some(data), ..
                },
            }) => writer.resident::<Code>(status, fields, data),
            body => writer.stream::<Code>(status, fields, body),
        }
    }
}

impl<'d> From<Chunk<'d>> for Body<'_, 'd> {
    fn from(data: Chunk<'d>) -> Self {
        Self {
            input: Input::Memory {
                length: data.owner().len(),
                data: Some(data),
            },
        }
    }
}

impl<'p, 'd> Reading<'p, 'd> {
    fn try_read(
        budget: &resident::Budget<'d>,
        file: fs::File,
        offset: fs::Offset,
    ) -> Result<Read<'d>, Error> {
        fs::ReadRequest::try_allocate(
            file,
            budget,
            transfer::NonZero::fixed_size::<CHUNK_BYTES>(),
            offset,
        )
        .map_err(Error::Buffer)
    }

    fn complete(
        &mut self,
        (request, result): (Read<'d>, Result<transfer::Len, read::Error>),
    ) -> Result<Chunk<'d>, Error> {
        let end = self.end;
        let amount = result.map_err(Error::Read)?;
        let offset = request.offset();
        let next = offset.checked_add(amount).map_err(Error::Offset)?;
        if next > end {
            return Err(Error::Changed {
                expected: end,
                observed: next,
            });
        }
        let (owner, read) = if next == end {
            (
                storage::Shared::<resident::State<'_>>::from(request.into_parts().1.into_parts().1),
                None,
            )
        } else if amount == transfer::Len::fixed::<CHUNK_BYTES>() {
            let (file, output, _) = request.into_parts();
            let read = Self::try_read(&self.budget, file, next)?;
            (
                storage::Shared::<resident::State<'_>>::from(output.into_parts().1),
                Some(read),
            )
        } else {
            let owner = self
                .budget
                .try_copy(&request.output())
                .map_err(Error::Copy)?;
            (owner, Some(request.at(next)))
        };
        let chunk = Chunk::try_new(owner).map_err(|_empty| Error::Truncated {
            expected: end,
            observed: offset,
        })?;
        self.read = read.map(|request| Operation::new(self.port, request));
        Ok(chunk)
    }
}

impl Source for Body<'_, '_> {
    fn length(&self) -> u64 {
        match &self.input {
            Input::Read(file) => file.end.get(),
            Input::Memory { length, .. } => *length as u64,
        }
    }
}

impl<'d> task::Stream<'d> for Body<'_, 'd> {
    type Item = Result<Chunk<'d>, Error>;

    fn is_final(&self) -> bool {
        match &self.input {
            Input::Read(file) => file.read.is_none(),
            Input::Memory { data, .. } => data.is_none(),
        }
    }

    fn poll_next(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Option<Self::Item>> {
        let (this, admit) = call.into_admit();
        let this = this.get_mut();
        match &mut this.input {
            Input::Read(file) => {
                if file.read.is_none() {
                    return Poll::Ready(None);
                }
                let reply = ready!(admit.poll_slot(Pin::new(&mut file.read)))?;
                Poll::Ready(Some(file.complete(reply)))
            }
            Input::Memory { data, .. } => {
                let Some(chunk) = data.take() else {
                    return Poll::Ready(None);
                };
                let mut head = chunk.into_owner();
                match head.try_split(CHUNK) {
                    Ok(rest) => {
                        *data = rest.map(Chunk::from);
                        Poll::Ready(Some(Ok(Chunk::from(head))))
                    }
                    Err(error) => {
                        *data = Some(Chunk::from(head));
                        Poll::Ready(Some(Err(Error::Retain(error))))
                    }
                }
            }
        }
    }
}
