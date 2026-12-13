use std::{num::NonZero, task::Poll};

use o3::alloc::Global;

use crate::json::{
    Error, Result,
    segment::{Document, Layout, Stored, ValueKind, cursor::Replay},
};

/// Decode plans originate from validated string fields of the same document.
/// The document retains their original ranges until the copy commits.
#[derive(Default)]
pub(in crate::json::segment) struct Plan {
    next: usize,
    copy: Option<(usize, Replay)>,
    copied: bool,
}

impl Plan {
    pub(super) fn try_step<F: Layout>(
        &mut self,
        scan: &mut Document<'_, F>,
        declared: &[usize],
        retained: Option<usize>,
        left: &mut usize,
    ) -> Result<Poll<bool>> {
        while let Some(budget) = NonZero::new(*left) {
            if let Some((_, replay)) = &mut self.copy
                && !replay.is_done()
            {
                *left -= replay.try_copy(&scan.input, budget)?.get();
                continue;
            }
            *left -= 1;
            if let Some((field, replay)) = &mut self.copy {
                let value = scan
                    .fields
                    .get_mut(*field)
                    .and_then(|entry| entry.value.as_mut())
                    .ok_or(Error::Invalid)?;
                let output = replay.try_finish()?;
                value.stored = if replay.is_decoded() {
                    Stored::Decoded(output)
                } else {
                    Stored::Copied(output)
                };
                self.copy = None;
                self.copied = true;
            } else {
                let field = match retained {
                    Some(count) => scan.fields[..count]
                        .get(self.next)
                        .map(|entry| entry.retained),
                    None => declared.get(self.next).copied(),
                };
                let Some(field) = field else {
                    return Ok(Poll::Ready(self.copied));
                };
                self.next += 1;
                if let Some(value) = scan
                    .fields
                    .get(field)
                    .and_then(|entry| entry.value.as_ref())
                {
                    let (cursor, end, len, decoded) = match (&value.stored, value.kind) {
                        (Stored::Frame(span), ValueKind::String { escapes }) if escapes != 0 => {
                            let cursor = span.content::<true>(&scan.input)?;
                            let end = span.end - 1;
                            (cursor, end, end - cursor.absolute - escapes, true)
                        }
                        (Stored::Bytes(span) | Stored::Frame(span), _)
                            if span
                                .start
                                .needs_copy(&scan.input, span.len())
                                .ok_or(Error::Invalid)? =>
                        {
                            (span.start, span.end, span.len(), false)
                        }
                        _ => continue,
                    };
                    let output = Global.try_vec(len).map_err(Error::Allocation)?;
                    self.copy = Some((field, Replay::new(cursor, end, output, decoded)));
                }
            }
        }
        Ok(Poll::Pending)
    }
}
