use std::{mem, task::Poll};

use dope::{
    core::{
        executor::task::{self, context},
        io::{fs, transfer},
    },
    manifold::file::read,
};
use o3::buffer::{resident, storage};
use sark_http::payload::response::dispatch::{Source, chunk::Chunk};

use crate::files::{CHUNK_BYTES, Error};

enum Stage<'p, 'd> {
    Read(read::Read<read::Release<storage::Owned<resident::Budget<'d>>>>),
    Wait(read::Ticket<'p, 'd, read::Read<read::Release<storage::Owned<resident::Budget<'d>>>>>),
    Done,
}

pub struct Body<'p, 'd> {
    port: &'p read::Port<'d>,
    budget: resident::Budget<'d>,
    end: fs::Offset,
    stage: Stage<'p, 'd>,
}

impl<'p, 'd> Body<'p, 'd> {
    pub(super) fn new<const HEAD: bool>(
        metadata: <read::Operation<'p, 'd, read::Metadata> as task::Fiber<'d>>::Output,
        port: &'p read::Port<'d>,
        budget: resident::Budget<'d>,
    ) -> Result<Option<Self>, Error> {
        let (file, metadata) = metadata?;
        let (kind, length, _) = metadata.map_err(Error::Metadata)?;
        if !kind.is_regular() {
            return Err(Error::Kind(kind));
        }
        let end = fs::Offset::from(length);
        let start = fs::Offset::fixed::<0>();
        if end == start {
            return Ok(None);
        }
        let stage = if HEAD {
            Stage::Done
        } else {
            Stage::Read(Self::try_read(&budget, file, start)?)
        };
        Ok(Some(Self {
            port,
            budget,
            end,
            stage,
        }))
    }

    fn try_read(
        budget: &resident::Budget<'d>,
        file: fs::File,
        offset: fs::Offset,
    ) -> Result<read::Read<read::Release<storage::Owned<resident::Budget<'d>>>>, Error> {
        read::Read::try_allocate(
            file,
            budget,
            transfer::NonZero::fixed_size::<CHUNK_BYTES>(),
            offset,
        )
        .map_err(Error::Buffer)
    }

    fn complete(
        &mut self,
        (request, result): (
            read::Read<read::Release<storage::Owned<resident::Budget<'d>>>>,
            Result<transfer::Len, read::Error>,
        ),
    ) -> Result<Chunk<'d>, Error> {
        let amount = result.map_err(Error::Read)?;
        let offset = request.offset();
        let next = offset.checked_add(amount).map_err(Error::Offset)?;
        if next > self.end {
            return Err(Error::Changed {
                expected: self.end,
                observed: next,
            });
        }
        let (owner, stage) = if next == self.end {
            (
                storage::Shared::<resident::State<'_>>::from(request.into_parts().1.into_parts().1),
                Stage::Done,
            )
        } else if amount == transfer::Len::fixed::<CHUNK_BYTES>() {
            let (file, output, _) = request.into_parts();
            let stage = Stage::Read(Self::try_read(&self.budget, file, next)?);
            (
                storage::Shared::<resident::State<'_>>::from(output.into_parts().1),
                stage,
            )
        } else {
            let owner = self
                .budget
                .try_copy(&request.output())
                .map_err(Error::Copy)?;
            (owner, Stage::Read(request.at(next)))
        };
        let chunk = Chunk::try_new(owner).map_err(|_empty| Error::Truncated {
            expected: self.end,
            observed: offset,
        })?;
        self.stage = stage;
        Ok(chunk)
    }
}

impl Source for Body<'_, '_> {
    fn length(&self) -> u64 {
        self.end.get()
    }
}

impl<'d> task::Stream<'d> for Body<'_, 'd> {
    type Item = Result<Chunk<'d>, Error>;

    fn is_final(&self) -> bool {
        matches!(self.stage, Stage::Done)
    }

    fn poll_next(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Option<Self::Item>> {
        let (this, cx) = call.into_parts();
        let this = this.get_mut();
        let ticket = match mem::replace(&mut this.stage, Stage::Done) {
            Stage::Read(request) => this.port.try_request(request, Some(cx.completion()))?,
            Stage::Wait(ticket) => match ticket.poll::<false>(Some(cx.completion())) {
                read::Poll::Pending(ticket) => ticket,
                read::Poll::Ready(ready) => return Poll::Ready(Some(this.complete(ready))),
            },
            Stage::Done => return Poll::Ready(None),
        };
        this.stage = Stage::Wait(ticket);
        Poll::Pending
    }
}
