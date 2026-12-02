mod section;

use o3::{
    buffer::hold,
    depot::{capacity, queue::ring},
};
use sark_core::manifold::stream::Boundary;

pub(in crate::conn) use section::Section;

use crate::{
    conn,
    conn::io::{
        replies,
        write::{self, Entry, Permit, Stage as _, budget},
    },
    stream,
};

pub struct Prepared<'a, 'd> {
    fields: Section<'a, 'd>,
    queues: &'a mut write::Queues<'d>,
    qpack: Option<stream::Target>,
    pending_encoder: &'a mut Option<ring::Fifo<(crate::frame::Prefix, u64)>>,
    encoder_capacity: capacity::Count,
}

impl<'a, 'd> Prepared<'a, 'd> {
    pub(in crate::conn) const fn new(
        fields: Section<'a, 'd>,
        queues: &'a mut write::Queues<'d>,
        qpack: Option<stream::Target>,
        pending_encoder: &'a mut Option<ring::Fifo<(crate::frame::Prefix, u64)>>,
        encoder_capacity: capacity::Count,
    ) -> Self {
        Self {
            fields,
            queues,
            qpack,
            pending_encoder,
            encoder_capacity,
        }
    }

    fn trailing(
        &mut self,
        body: Option<replies::Data<'d>>,
        boundary: Boundary,
    ) -> Option<Entry<'d>> {
        match body {
            Some(body) => Some(Entry::planned(
                budget::WriteClass::Regular,
                body.plan,
                boundary,
            )),
            None => {
                if matches!(boundary, Boundary::End) {
                    self.fields.entry.finish();
                }
                None
            }
        }
    }

    pub fn commit(
        mut self,
        body: Option<replies::Data<'d>>,
        boundary: Boundary,
    ) -> Result<hold::Charge, conn::Error> {
        let trailing = self.trailing(body, boundary);
        let qpack = match self.encode_qpack() {
            Ok(qpack) => qpack,
            Err(error) => {
                self.discard();
                return Err(error);
            }
        };
        if let Some(entry) = trailing.as_ref()
            && self.fields.entry.charge().try_add(entry.charge()).is_err()
            && let Err(error) = self.fields.entry.retained().try_add(entry.retained())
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
            entry: fields,
            qpack: commit,
        } = fields;
        let retained = match (qpack, trailing) {
            (None, None) => match Permit::new(queues, [(target, fields)]) {
                Ok(permit) => {
                    commit.clear();
                    permit.commit::<hold::evidence::On>()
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
                    permit.commit::<hold::evidence::On>()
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
                        permit.commit::<hold::evidence::On>()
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
                        permit.commit::<hold::evidence::On>()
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

    pub(crate) fn defer(
        mut self,
        body: Option<replies::Data<'d>>,
        boundary: Boundary,
    ) -> Result<replies::Pending<'d>, conn::Error> {
        let trailing = self.trailing(body, boundary);
        if let Err(error) = self.stage(&trailing) {
            self.discard();
            return Err(error);
        }
        let Section { entry, qpack, .. } = self.fields;
        qpack.defer();
        Ok(replies::Pending::new(entry, trailing))
    }

    pub(crate) fn discard(self) {
        self.fields.discard();
    }

    fn stage(&mut self, trailing: &Option<Entry<'d>>) -> Result<(), conn::Error> {
        let mut charge = self.fields.entry.charge();
        let count = if let Some(trailing) = trailing {
            charge = budget::WriteClass::Regular.try_add(charge, trailing.charge())?;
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
            .check_pending(charge, budget::WriteClass::Regular)?;
        let Some((target, mut prefix)) = self.encode_qpack()? else {
            return Ok(());
        };
        if self
            .pending_encoder
            .as_ref()
            .is_none_or(ring::Fifo::is_empty)
        {
            let rejected = match Permit::new(self.queues, [(target, prefix)]) {
                Ok(permit) => {
                    permit.commit::<hold::evidence::Off>();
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
            .check_pending(prefix.charge(), budget::WriteClass::Critical)?;
        let queue = match &mut *self.pending_encoder {
            Some(queue) => queue,
            empty @ None => {
                empty.insert(ring::Fifo::try_new(self.encoder_capacity).map_err(|error| {
                    conn::Error::Encode(crate::qpack::encoder::Error::Allocation(error))
                })?)
            }
        };
        // Every queued prefix protects a distinct unreceived insertion. This
        // same encoder admitted at least one more; none can be evicted below its
        // known-received floor. The FIFO uses that table's maximum / 32 extent.
        raw::defer(queue, prefix, self.fields.qpack.base());
        Ok(())
    }

    fn encode_qpack(&self) -> Result<Option<(stream::Target, crate::frame::Prefix)>, conn::Error> {
        let len = self.fields.qpack.wire_len();
        if len == 0 {
            return Ok(None);
        }
        let target = self.qpack.ok_or(conn::Error::EncoderMissing)?;
        let prefix = crate::frame::Prefix::try_encode(&self.fields.qpack, len)?;
        Ok(Some((target, prefix)))
    }
}

mod raw {
    use super::*;

    pub(super) fn defer(
        queue: &mut ring::Fifo<(crate::frame::Prefix, u64)>,
        prefix: crate::frame::Prefix,
        base: u64,
    ) {
        // Called only by the exact encoder/FIFO pair after the new journal has
        // admitted a nonempty insertion batch while all queued batches are pinned.
        unsafe { o3::depot::raw::RingEdit::vacant_raw(queue) }.push_back((prefix, base));
    }
}
