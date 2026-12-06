mod section;

use dope_quic::stream::send::Buffer;
use o3::{
    buffer::hold::{self, evidence},
    depot::{capacity, queue::ring},
    mem::{Rejected, slot},
};
use sark_core::manifold::stream::Boundary;

pub(in crate::conn) use section::Section;

use crate::{
    conn::io::{
        self, replies,
        write::{self, Entry, Stage as _, budget},
    },
    conn::{self, output::WriteCharge},
    frame, stream,
};

pub struct Prepared<'a, 'd> {
    pub(super) fields: Section<'a, 'd>,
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

    pub fn commit(
        self,
        body: Option<replies::Data<'d>>,
        boundary: Boundary,
    ) -> Result<hold::Charge, conn::Error> {
        let trailing = body.map(|body| body.entry(boundary));
        let qpack = match self.encode_qpack() {
            Ok(qpack) => qpack,
            Err(error) => {
                self.discard();
                return Err(error);
            }
        };
        let charge = self.fields.content.charge();
        if let Some(entry) = trailing.as_ref()
            && charge.try_add(entry.charge()).is_err()
            && let Err(error) = self.fields.content.retained().try_add(entry.retained())
        {
            self.discard();
            return Err(conn::Error::Retention(error));
        }
        let qpack = qpack.map(|(target, prefix)| {
            (
                target,
                Entry::single(budget::WriteClass::Critical, prefix, Boundary::More),
            )
        });
        let Self { fields, queues, .. } = self;
        let Section {
            target,
            content,
            qpack: commit,
        } = fields;
        let fields = Entry::fields(
            content,
            charge,
            if trailing.is_some() {
                Boundary::More
            } else {
                boundary
            },
        );
        let written = match (qpack, trailing) {
            (None, None) => publish(queues, [(target, fields)]),
            (Some(qpack), None) => publish(queues, [qpack, (target, fields)]),
            (None, Some(trailing)) => publish(queues, [(target, fields), (target, trailing)]),
            (Some(qpack), Some(trailing)) => {
                publish(queues, [qpack, (target, fields), (target, trailing)])
            }
        };
        match written {
            Ok([retained]) => {
                commit.clear();
                Ok(retained)
            }
            Err(error) => {
                commit.discard();
                Err(error)
            }
        }
    }

    pub(crate) fn defer<'out, I>(
        mut self,
        output: slot::raw::Vacant<'out, replies::Pending<'d, I>>,
        initial: I,
        body: Option<Buffer<'d>>,
        boundary: Boundary,
    ) -> Result<slot::Occupied<'out, replies::Pending<'d, I>>, conn::Error> {
        let body = match body {
            Some(body) => match replies::Data::try_new(body) {
                Ok(body) => Some(body),
                Err((error, _)) => {
                    self.discard();
                    return Err(conn::Error::Reply(error));
                }
            },
            None => None,
        };
        let charge = self.fields.content.charge();
        if let Err(error) = self.stage(charge, body.as_ref()) {
            self.discard();
            return Err(error);
        }
        let Section { content, qpack, .. } = self.fields;
        qpack.defer();
        Ok(io::raw::write(
            output, initial, content, charge, body, boundary,
        ))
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

    fn stage(
        &mut self,
        mut charge: WriteCharge,
        body: Option<&replies::Data<'_>>,
    ) -> Result<(), conn::Error> {
        let count = if let Some(body) = body {
            charge = budget::WriteClass::Regular.try_add(charge, body.plan.charge())?;
            2
        } else {
            1
        };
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
        let Some((target, mut prefix)) = self.encode_qpack()? else {
            return Ok(());
        };
        if self.pending.as_ref().is_none_or(ring::Fifo::is_empty) {
            let rejected = match self
                .queues
                .try_write::<evidence::Off, _, 1>([(target, prefix)])
            {
                Ok([]) => return Ok(()),
                Err(rejected) => rejected,
            };
            let ([(_, owner)], error) = rejected.into_parts();
            if !self.queues.is_pressure(&error) {
                return Err(error);
            }
            prefix = owner;
        }
        self.queues
            .write_budget
            .check(prefix.charge(), budget::WriteClass::Critical)?;
        io::raw::enqueue(self, prefix)
    }
}

fn publish<'d, const N: usize>(
    queues: &mut write::Queues<'d>,
    entries: [(stream::Target, Entry<'d>); N],
) -> Result<[hold::Charge; 1], conn::Error> {
    queues
        .try_write::<evidence::On, _, N>(entries)
        .map_err(Rejected::discard)
}
