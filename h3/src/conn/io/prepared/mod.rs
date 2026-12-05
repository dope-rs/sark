pub(in crate::conn::io) mod sealed;
mod section;

use o3::{
    buffer::hold::{self, evidence},
    depot::{capacity, queue::ring},
    mem::slot,
};
use sark_core::manifold::stream::Boundary;

pub(in crate::conn) use section::Section;

use crate::{
    conn::io::{
        replies,
        write::{self, Entry, Permit, Stage as _, budget},
    },
    conn::{self, output::WriteCharge},
    frame, stream,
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
        let [retained] = match (qpack, trailing) {
            (None, None) => match Permit::new(queues, [(target, fields)]) {
                Ok(permit) => {
                    commit.clear();
                    permit.commit::<evidence::On>()
                }
                Err(rejected) => {
                    let error = rejected.discard();
                    commit.discard();
                    return Err(error);
                }
            },
            (Some(qpack), None) => match Permit::new(queues, [qpack, (target, fields)]) {
                Ok(permit) => {
                    commit.clear();
                    permit.commit::<evidence::On>()
                }
                Err(rejected) => {
                    let error = rejected.discard();
                    commit.discard();
                    return Err(error);
                }
            },
            (None, Some(trailing)) => {
                match Permit::new(queues, [(target, fields), (target, trailing)]) {
                    Ok(permit) => {
                        commit.clear();
                        permit.commit::<evidence::On>()
                    }
                    Err(rejected) => {
                        let error = rejected.discard();
                        commit.discard();
                        return Err(error);
                    }
                }
            }
            (Some(qpack), Some(trailing)) => {
                match Permit::new(queues, [qpack, (target, fields), (target, trailing)]) {
                    Ok(permit) => {
                        commit.clear();
                        permit.commit::<evidence::On>()
                    }
                    Err(rejected) => {
                        let error = rejected.discard();
                        commit.discard();
                        return Err(error);
                    }
                }
            }
        };
        Ok(retained)
    }

    pub(crate) fn defer<'out>(
        mut self,
        body: Option<replies::Data<'d>>,
        boundary: Boundary,
        output: slot::raw::Vacant<'out, replies::Pending<'d>>,
    ) -> Result<slot::Occupied<'out, replies::Pending<'d>>, conn::Error> {
        let charge = self.fields.content.charge();
        if let Err(error) = self.stage(charge, body.as_ref()) {
            self.discard();
            return Err(error);
        }
        let Section { content, qpack, .. } = self.fields;
        qpack.defer();
        Ok(sealed::write(output, content, charge, body, boundary))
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
            let rejected = match Permit::new(self.queues, [(target, prefix)]) {
                Ok(permit) => {
                    permit.commit::<evidence::Off>();
                    return Ok(());
                }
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
        sealed::queue_encoder(self, prefix)
    }
}
