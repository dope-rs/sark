use std::{convert::Infallible, mem};

use dope_core::driver::schedule::clock::Check;
use miniz_oxide::inflate::{
    TINFLStatus,
    core::{DecompressorOxide, decompress_with_limit, inflate_flags},
};
use o3::buffer::{
    self, resident,
    storage::Owned,
    write::{self, Commit, SpareExt as _},
};

use crate::http::payload::{
    compress::inflate::{Checked, Count, DecodeError, Error, Failure, Part, Plan, checked::STEP},
    crc32::Hasher,
};

#[derive(Default)]
pub struct Gzip(DecompressorOxide, Hasher);

const _: () = assert!(
    mem::size_of::<Gzip>() == mem::size_of::<DecompressorOxide>() + mem::size_of::<usize>()
);

/// The current member can span a reallocation. Its history begins at `start`.
struct Member {
    start: usize,
    len: usize,
    checksum: Hasher,
}

impl Member {
    fn written(&self) -> usize {
        self.start + self.len
    }

    fn failed(&self, offset: Count, cause: TINFLStatus) -> Failure {
        let written = self.written();
        Failure::new(
            Error::Inflate {
                offset,
                output: written,
                cause,
            },
            written,
        )
    }
}

impl Gzip {
    /// Admits the header with checkpoints during bounded scans and CRC updates.
    pub fn try_plan<'a, const N: usize, I: Iterator<Item = &'a [u8]>, E: Copy>(
        &self,
        segments: I,
        hint: usize,
        checks: &[Check<'_, E>; N],
    ) -> Result<Plan<'a, I>, Checked<Failure, E>> {
        for check in checks {
            check.check().map_err(Checked::Check)?;
        }
        Plan::try_header(segments, hint, Some(&self.1), checks)
    }

    pub fn decode<'a, I: Iterator<Item = &'a [u8]>>(
        &mut self,
        segments: I,
        output: write::raw::Spare<'_>,
    ) -> Result<(), Failure> {
        let plan = self
            .try_plan::<0, _, Infallible>(segments, 0, &[])
            .map_err(Checked::into_work)?;
        self.decode_plan(plan, output)
    }

    pub fn decode_plan<'a, I: Iterator<Item = &'a [u8]>>(
        &mut self,
        mut plan: Plan<'a, I>,
        mut output: write::raw::Spare<'_>,
    ) -> Result<(), Failure> {
        let capacity = output.len();
        if capacity < plan.size_hint {
            return Err(Failure::new(
                Error::Length {
                    expected: plan.size_hint,
                    actual: capacity,
                },
                0,
            ));
        }
        let mut member = self.member(0);
        let complete = self
            .try_fill::<_, Failure, Infallible, 0>(
                &mut plan,
                &mut member,
                output.as_mut_slice(),
                &[],
            )
            .map_err(Checked::into_work)?;
        let written = member.written();
        if !complete {
            return Err(Failure::new(Error::Output { capacity, written }, written));
        }
        if written != capacity {
            return Err(Failure::new(
                Error::Length {
                    expected: capacity,
                    actual: written,
                },
                written,
            ));
        }
        Commit::commit(output);
        Ok(())
    }

    /// Decodes into one owned allocation; checkpoints bound each work chunk to 64 KiB.
    pub fn decode_owned<'a, 'd, const N: usize, I: Iterator<Item = &'a [u8]>, E: Copy>(
        &mut self,
        mut plan: Plan<'a, I>,
        limit: usize,
        budget: &resident::Budget<'d>,
        checks: &[Check<'_, E>; N],
    ) -> Result<Owned<resident::Budget<'d>>, Checked<DecodeError, E>> {
        if plan.size_hint > limit {
            return Err(Checked::Work(DecodeError::SizeLimit {
                actual: plan.size_hint,
                limit,
            }));
        }
        for check in checks {
            check.check().map_err(Checked::Check)?;
        }
        let free = buffer::raw::Policy::available(*budget);
        let seed = plan.size_hint.min(STEP);
        let mut output = Owned::try_allocate(*budget, seed).map_err(|cause| {
            Checked::Work(DecodeError::Allocation {
                requested: seed,
                available: free,
                cause,
            })
        })?;
        fill(&mut output, checks).map_err(Checked::Check)?;
        let mut member = self.member(0);
        while !self.try_fill::<_, DecodeError, E, N>(
            &mut plan,
            &mut member,
            output.as_mut(),
            checks,
        )? {
            let current = output.len();
            if current == limit {
                return Err(Checked::Work(DecodeError::SizeLimit {
                    actual: current.saturating_add(1),
                    limit,
                }));
            }
            if current == output.capacity() {
                for check in checks {
                    check.check().map_err(Checked::Check)?;
                }
                let free = buffer::raw::Policy::available(*budget);
                let target = current
                    .saturating_mul(2)
                    .min(current.saturating_add(free))
                    .max(current + 1)
                    .min(limit);
                output.try_reserve(*budget, target).map_err(|cause| {
                    Checked::Work(DecodeError::Allocation {
                        requested: target,
                        available: free,
                        cause,
                    })
                })?;
            }
            fill(&mut output, checks).map_err(Checked::Check)?;
        }
        buffer::raw::Target::truncate(&mut output, member.written());
        for check in checks {
            check.check().map_err(Checked::Check)?;
        }
        Ok(output)
    }

    fn member(&mut self, start: usize) -> Member {
        self.0.init();
        Member {
            start,
            len: 0,
            checksum: self.1.clone(),
        }
    }

    /// Returns false only when the caller must supply more output space.
    fn try_fill<'a, I, D: From<Failure>, E: Copy, const N: usize>(
        &mut self,
        input: &mut Plan<'a, I>,
        member: &mut Member,
        output: &mut [u8],
        checks: &[Check<'_, E>; N],
    ) -> Result<bool, Checked<D, E>>
    where
        I: Iterator<Item = &'a [u8]>,
    {
        let mut body = output
            .get_mut(member.start..)
            .ok_or_else(|| member.failed(input.consumed, TINFLStatus::Failed))?;
        loop {
            loop {
                for check in checks {
                    check.check().map_err(Checked::Check)?;
                }
                let src = input
                    .chunk(Part::Deflate, checks)
                    .map_err(|error| error.failed::<D>(member.written()))?;
                let limit = if N == 0 { usize::MAX } else { STEP };
                let flags = inflate_flags::TINFL_FLAG_HAS_MORE_INPUT
                    | inflate_flags::TINFL_FLAG_USING_NON_WRAPPING_OUTPUT_BUF;
                let (status, read, wrote) =
                    decompress_with_limit(&mut self.0, src, body, member.len, limit, flags);
                let end = member.len.saturating_add(wrote);
                let produced = match body.get(member.len..end) {
                    Some(bytes) if read <= src.len() && wrote <= limit => bytes,
                    _ => return Err(member.failed(input.consumed, TINFLStatus::Failed).into()),
                };
                input.take(read);
                member.checksum.update(produced);
                member.len = end;
                match status {
                    TINFLStatus::Done => break,
                    TINFLStatus::NeedsMoreInput | TINFLStatus::HasMoreOutput
                        if read != 0 || wrote != 0 => {}
                    TINFLStatus::HasMoreOutput => return Ok(false),
                    cause => return Err(member.failed(input.consumed, cause).into()),
                }
            }
            let written = member.written();
            let expected = u32::from_le_bytes(
                input
                    .read(Part::Trailer, checks)
                    .map_err(|error| error.failed::<D>(written))?,
            );
            let actual = member.checksum.clone().finalize();
            if actual != expected {
                return Err(Failure::new(Error::Checksum { expected, actual }, written).into());
            }
            let expected = u32::from_le_bytes(
                input
                    .read(Part::Trailer, checks)
                    .map_err(|error| error.failed::<D>(written))?,
            );
            if member.len as u32 != expected {
                return Err(Failure::new(
                    Error::Length {
                        expected: expected as usize,
                        actual: member.len,
                    },
                    written,
                )
                .into());
            }
            match input.next(checks).map_err(Checked::Check)? {
                None => return Ok(true),
                Some([0x1f, ..]) => {
                    for check in checks {
                        check.check().map_err(Checked::Check)?;
                    }
                    input
                        .header(Some(&self.1), checks)
                        .map_err(|error| error.failed::<D>(written))?;
                }
                Some(_) => {
                    let bytes = input.remaining(checks).map_err(Checked::Check)?;
                    return Err(Failure::new(Error::Trailing { bytes }, written).into());
                }
            }
            body = body
                .get_mut(member.len..)
                .ok_or_else(|| member.failed(input.consumed, TINFLStatus::Failed))?;
            *member = self.member(written);
        }
    }
}

fn fill<const N: usize, E: Copy>(
    output: &mut Owned<resident::Budget<'_>>,
    checks: &[Check<'_, E>; N],
) -> Result<(), E> {
    static ZERO: [u8; STEP] = [0; STEP];
    let mut spare = output.spare();
    if spare.remaining() != 0 {
        for check in checks {
            check.check()?;
        }
    }
    spare.write(&ZERO);
    Commit::commit(spare);
    Ok(())
}
