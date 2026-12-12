mod section;

use dope_quic::stream::release;
use o3::{
    buffer::hold::evidence,
    depot::{capacity, queue::ring},
    mem::Rejected,
};
use sark_core::manifold::stream::Boundary;

pub(in crate::conn) use section::Section;

use crate::{
    conn::io::{
        replies, sealed,
        write::{self, Entry, Stage as _, budget},
    },
    conn::{
        self, Refusal,
        output::{Overflow, WriteCharge},
    },
    frame, stream,
};

pub struct Prepared<'a, 'd> {
    pub(in crate::conn::io) fields: Section<'a, 'd>,
    queues: &'a mut write::Queues<'d>,
    qpack: Option<stream::Target>,
    pub(super) pending: &'a mut Option<ring::Fifo<(frame::Prefix, u64)>>,
    pub(super) capacity: capacity::Count,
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
                self.discard();
                return Err(Refusal::Fatal(error));
            }
        };
        let head = self.fields.content.charge();
        let regular = match &body {
            Some(body) => head.try_add(body.plan.charge()),
            None => Ok(head),
        };
        let trailing = body.map(|body| Entry::new(body.plan.into_content(), boundary));
        if let Some(entry) = trailing.as_ref()
            && regular.is_err()
            && let Err(error) = self
                .fields
                .content
                .retained()
                .try_add(entry.content.retained())
        {
            self.discard();
            return Err(Refusal::Fatal(conn::Error::Retention(error)));
        }
        let (qpack, critical) = match qpack {
            Some((target, prefix)) => {
                let charge = prefix.charge();
                (
                    Some((target, Entry::single(prefix, Boundary::More))),
                    charge,
                )
            }
            None => (None, WriteCharge::default()),
        };
        let Self { fields, queues, .. } = self;
        let Section {
            target,
            content,
            qpack: commit,
        } = fields;
        let fields = Entry::new(
            content,
            if trailing.is_some() {
                Boundary::More
            } else {
                boundary
            },
        );
        let written = match (qpack, trailing) {
            (None, None) => publish::<M, 1, false>(queues, [(target, fields)], regular, critical),
            (Some(qpack), None) => {
                publish::<M, 2, true>(queues, [qpack, (target, fields)], regular, critical)
            }
            (None, Some(trailing)) => publish::<M, 2, false>(
                queues,
                [(target, fields), (target, trailing)],
                regular,
                critical,
            ),
            (Some(qpack), Some(trailing)) => publish::<M, 3, true>(
                queues,
                [qpack, (target, fields), (target, trailing)],
                regular,
                critical,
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

    pub(crate) fn discard(self) {
        self.fields.discard();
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

    pub(in crate::conn::io) fn stage<const FALLBACK: bool>(
        &self,
        body: Option<WriteCharge>,
    ) -> Result<(WriteCharge, bool), conn::Error> {
        let head = self.fields.content.charge();
        match body {
            Some(body) => match head
                .try_add(body)
                .map_err(Overflow::regular)
                .and_then(|charge| self.regular(charge, 2))
            {
                Ok(charge) => Ok((charge, true)),
                Err(_) if FALLBACK => Ok((self.regular(head, 1)?, false)),
                Err(error) => Err(error),
            },
            None => Ok((self.regular(head, 1)?, false)),
        }
    }

    fn regular(&self, charge: WriteCharge, count: usize) -> Result<WriteCharge, conn::Error> {
        if count > self.queues.regular_write_limit {
            return Err(conn::Error::QueueRegular {
                queued: 0,
                additional: count,
                limit: self.queues.regular_write_limit,
            });
        }
        self.queues
            .write_budget
            .check(charge, budget::WriteClass::Regular)?;
        Ok(charge)
    }

    pub(in crate::conn::io) fn stage_qpack(&mut self) -> Result<(), conn::Error> {
        let Some((target, mut prefix)) = self.encode_qpack()? else {
            return Ok(());
        };
        let critical = prefix.charge();
        if self.pending.as_ref().is_none_or(ring::Fifo::is_empty) {
            let rejected = match self.queues.try_write::<evidence::Off, _, 1, true>(
                [(target, prefix)],
                Ok(WriteCharge::default()),
                critical,
            ) {
                Ok([]) => return Ok(()),
                Err(rejected) => rejected,
            };
            let ([(_, owner)], error) = rejected.into_parts();
            if let Refusal::Fatal(error) = error {
                return Err(error);
            }
            prefix = owner;
        }
        self.queues
            .write_budget
            .check(critical, budget::WriteClass::Critical)?;
        sealed::enqueue(self, prefix)
    }
}

fn publish<'d, M: release::Mode, const N: usize, const CRITICAL_FIRST: bool>(
    queues: &mut write::Queues<'d>,
    entries: [(stream::Target, Entry<'d>); N],
    regular: Result<WriteCharge, Overflow>,
    critical: WriteCharge,
) -> Result<M::Projection, Refusal> {
    queues
        .try_write::<M, _, N, CRITICAL_FIRST>(entries, regular, critical)
        .map_err(Rejected::discard)
}
