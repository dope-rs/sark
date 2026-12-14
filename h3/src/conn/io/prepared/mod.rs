mod section;

use dope_quic::stream::{Charge, release, send};
use o3::{
    buffer::hold::evidence,
    depot::{capacity, queue::ring},
    mem::slot,
};
use sark_core::{http::payload::response::dispatch::chunk::Chunk, manifold::stream::Boundary};

pub(in crate::conn) use section::Section;

use crate::{
    conn::{
        self, Refusal,
        io::{
            Heads,
            replies::{self, Pending},
            sealed,
            write::{self, Entry, Stage as _, budget, plan::Plan},
        },
        output::{Content, Overflow, WriteCharge},
    },
    frame,
    qpack::encoder,
    stream,
};

pub struct Prepared<'a, 'd> {
    fields: Section<'a, 'd>,
    queues: &'a mut write::Queues<'d>,
    qpack: Option<stream::Target>,
    pending: &'a mut Option<ring::Fifo<(frame::Prefix, u64)>>,
    capacity: capacity::Count,
}

impl<'a, 'd> Prepared<'a, 'd> {
    pub(in crate::conn) const fn new(
        fields: Section<'a, 'd>,
        queues: &'a mut write::Queues<'d>,
        qpack: Option<stream::Target>,
        pending: &'a mut Option<ring::Fifo<(frame::Prefix, u64)>>,
        capacity: capacity::Count,
    ) -> Self {
        Self {
            fields,
            queues,
            qpack,
            pending,
            capacity,
        }
    }

    pub fn commit<M: release::Mode>(
        self,
        body: Option<replies::Data<'d>>,
        boundary: Boundary,
    ) -> Result<M::Projection, Refusal> {
        let qpack = match self.encode_qpack() {
            Ok(qpack) => qpack,
            Err(error) => {
                self.fields.discard();
                return Err(Refusal::Fatal(error));
            }
        };
        let head = self.fields.content.charge();
        let regular = match &body {
            Some(body) => head.try_add(body.plan.charge()),
            None => Ok(head),
        };
        let trailing = body.map(|body| Entry::new(body.into(), boundary));
        if let Some(entry) = trailing.as_ref()
            && regular.is_err()
            && let Err(error) = self
                .fields
                .content
                .retained()
                .try_add(entry.content.retained())
        {
            self.fields.discard();
            return Err(Refusal::Fatal(conn::Error::Retention(error)));
        }
        let qpack = qpack.map(|(target, prefix)| (target, Entry::single(prefix, Boundary::More)));
        let Self { fields, queues, .. } = self;
        let Section {
            target,
            content,
            qpack: commit,
        } = fields;
        let fields = Entry::head(content, trailing.as_ref(), boundary);
        let first = (target, fields);
        let written = match (qpack, trailing) {
            (None, None) => Self::publish::<M, 1, 0, false>(queues, [first], [[]], regular),
            (None, Some(body)) => {
                Self::publish::<M, 1, 1, false>(queues, [first], [[body]], regular)
            }
            (Some(qpack), None) => {
                Self::publish::<M, 2, 0, true>(queues, [qpack, first], [[], []], regular)
            }
            (Some(qpack), Some(body)) => Self::publish::<M, 3, 0, true>(
                queues,
                [qpack, first, (target, body)],
                [[], [], []],
                regular,
            ),
        };
        match written {
            Ok(retained) => {
                commit.apply::<true>();
                Ok(retained)
            }
            Err(error) => {
                commit.discard();
                Err(error)
            }
        }
    }

    fn publish<M: release::Mode, const K: usize, const R: usize, const CRITICAL: bool>(
        queues: &mut write::Queues<'d>,
        heads: Heads<Entry<'d>, K>,
        tails: [[Entry<'d>; R]; K],
        regular: Result<WriteCharge, Overflow>,
    ) -> Result<M::Projection, Refusal> {
        let critical = if CRITICAL {
            heads[0].1.charge()
        } else {
            WriteCharge::default()
        };
        sealed::append::<M, _, _, K, R, CRITICAL>(queues, heads, tails, regular, critical, ())
            .map_err(|rejected| {
                let Ok(error) = rejected.discard();
                error
            })
    }

    fn encode_qpack(&self) -> Result<Option<(stream::Target, frame::Prefix)>, conn::Error> {
        let len = self.fields.qpack.wire_len();
        if len == 0 {
            return Ok(None);
        }
        let target = self.qpack.ok_or(conn::Error::EncoderMissing)?;
        let prefix = frame::Prefix::try_encode(&self.fields.qpack, len)?;
        Ok(Some((target, prefix)))
    }

    fn stage<const FALLBACK: bool>(
        &self,
        body: Option<WriteCharge>,
    ) -> Result<(WriteCharge, bool), conn::Error> {
        let head = self.fields.content.charge();
        match body {
            Some(body) => match head
                .try_add(body)
                .map_err(Overflow::regular)
                .and_then(|charge| self.queues.regular(charge, 2))
            {
                Ok(charge) => Ok((charge, true)),
                Err(_) if FALLBACK => Ok((self.queues.regular(head, 1)?, false)),
                Err(error) => Err(error),
            },
            None => Ok((self.queues.regular(head, 1)?, false)),
        }
    }

    fn stage_qpack(&mut self) -> Result<(), conn::Error> {
        let Some((target, prefix)) = self.encode_qpack()? else {
            return Ok(());
        };
        let (prefix, critical) = if self.pending.as_ref().is_none_or(ring::Fifo::is_empty) {
            let rejected = match self
                .queues
                .try_write::<evidence::Off, _, true>(target, prefix)
            {
                Ok([]) => return Ok(()),
                Err(rejected) => rejected,
            };
            let (owner, error) = rejected.into_parts();
            if let Refusal::Fatal(error) = error {
                return Err(error);
            }
            owner
        } else {
            let critical = prefix.charge();
            (prefix, critical)
        };
        self.queues
            .write_budget
            .check(critical, budget::WriteClass::Critical)?;
        let queue = match &mut *self.pending {
            Some(queue) => queue,
            vacant @ None => vacant.insert(
                ring::Fifo::try_new(self.capacity)
                    .map_err(|error| conn::Error::Encode(encoder::Error::Allocation(error)))?,
            ),
        };
        queue
            .try_vacant()
            .map_err(conn::Error::QueueEncoder)?
            .push_back((prefix, self.fields.qpack.base()));
        Ok(())
    }

    pub(crate) fn defer<'s, I>(
        draft: slot::Occupied<'_, Self>,
        output: slot::Vacant<'s, Pending<'d, I>>,
        initial: I,
        body: Option<impl replies::Frame<'d>>,
        boundary: Boundary,
    ) -> Result<slot::Occupied<'s, Pending<'d, I>>, conn::Error> {
        let (charge, body) = match body.map(replies::Frame::admit).transpose() {
            Ok(body) => body.unzip(),
            Err(error) => {
                draft.into_inner().fields.discard();
                return Err(conn::Error::Reply(error));
            }
        };
        let (draft, charge, _) = Self::admit::<false>(draft, charge)?;
        Ok(Self::store(draft, output, initial, charge, body, boundary))
    }

    pub(crate) fn resident<'s, I>(
        draft: slot::Occupied<'_, Self>,
        output: slot::Vacant<'s, Pending<'d, I>>,
        [full, stream]: [I; 2],
        plan: Plan<Chunk<'d>>,
        limit: &send::Limit,
    ) -> Result<(slot::Occupied<'s, Pending<'d, I>>, Option<Chunk<'d>>), conn::Error> {
        let charge = plan.charge();
        let fits = limit.fits(Charge {
            wire_bytes: charge.wire_bytes,
            resident_bytes: charge.resident_bytes,
            segments: 2,
        });
        let (draft, charge, trailing) = Self::admit::<true>(draft, fits.then_some(charge))?;
        let (initial, body, boundary, source) = if trailing {
            (full, Some(plan.into_content()), Boundary::End, None)
        } else {
            (stream, None, Boundary::More, Some(plan.into_payload()))
        };
        Ok((
            Self::store(draft, output, initial, charge, body, boundary),
            source,
        ))
    }

    fn admit<'p, const FALLBACK: bool>(
        mut draft: slot::Occupied<'p, Self>,
        body: Option<WriteCharge>,
    ) -> Result<(slot::Occupied<'p, Self>, WriteCharge, bool), conn::Error> {
        match draft.stage::<FALLBACK>(body).and_then(|pair| {
            draft.get_mut().stage_qpack()?;
            Ok(pair)
        }) {
            Ok((charge, tail)) => Ok((draft, charge, tail)),
            Err(error) => {
                draft.into_inner().fields.discard();
                Err(error)
            }
        }
    }

    fn store<'s, I>(
        draft: slot::Occupied<'_, Self>,
        output: slot::Vacant<'s, Pending<'d, I>>,
        initial: I,
        charge: WriteCharge,
        body: Option<impl Into<Content<'d>>>,
        boundary: Boundary,
    ) -> slot::Occupied<'s, Pending<'d, I>> {
        let fields = draft.into_inner().fields;
        let trailing = body.map(|body| Entry::new(body.into(), boundary));
        output.insert(Pending::new(
            initial,
            fields.content,
            trailing,
            boundary,
            charge,
            fields.qpack.apply::<false>().1,
        ))
    }
}
