use crate::{
    conn::{self, io::write::budget},
    qpack::{
        self, decoder,
        decoder::state::{self, Candidate, State},
        stream,
    },
};

#[must_use = "prepared feedback must be committed after its protocol transition"]
pub(in crate::conn) struct Prepared<'a> {
    feedback: Candidate<'a>,
    budget: &'a mut budget::WriteBudget,
}

impl Prepared<'_> {
    pub(in crate::conn) fn commit(self) {
        self.budget.record(self.feedback.commit());
    }
}

pub(in crate::conn) struct Feedback<'a> {
    wire: &'a mut State,
    budget: &'a mut budget::WriteBudget,
}

impl<'a> Feedback<'a> {
    pub(in crate::conn) const fn new(
        wire: &'a mut State,
        budget: &'a mut budget::WriteBudget,
    ) -> Self {
        Self { wire, budget }
    }

    fn limit(wire: &State, budget: &budget::WriteBudget, prefix: usize) -> usize {
        let inline = qpack::FEEDBACK_CAPACITY - prefix;
        let used = wire.len().min(inline);
        used + budget.wire_left().saturating_sub(prefix).min(inline - used)
    }

    fn available(&self, session: &conn::SessionState) -> usize {
        Self::limit(
            self.wire,
            self.budget,
            usize::from(session.qpack_decoder.is_none()),
        )
    }

    pub(in crate::conn) fn can_prepare(
        wire: &State,
        budget: &budget::WriteBudget,
        session: &conn::SessionState,
        inst: stream::Instruction,
    ) -> bool {
        let limit = Self::limit(wire, budget, usize::from(session.qpack_decoder.is_none()));
        wire.can_prepare(inst, limit)
    }

    pub(in crate::conn) fn try_section(
        self,
        _: qpack::Reference,
        id: u64,
        session: &conn::SessionState,
    ) -> Result<Prepared<'a>, conn::Error> {
        self.prepare(
            stream::Instruction::SectionAcknowledgment { stream_id: id },
            session,
        )
    }

    pub(in crate::conn) fn try_cancel(
        self,
        id: u64,
        session: &conn::SessionState,
    ) -> Result<Prepared<'a>, conn::Error> {
        self.prepare(
            stream::Instruction::StreamCancellation { stream_id: id },
            session,
        )
    }

    fn prepare(
        self,
        inst: stream::Instruction,
        session: &conn::SessionState,
    ) -> Result<Prepared<'a>, conn::Error> {
        let limit = self.available(session);
        let feedback = self
            .wire
            .try_prepare(inst, limit)
            .map_err(|error| match error {
                state::Error::Capacity(capacity)
                    if usize::from(capacity.additional) > self.budget.wire_limit() =>
                {
                    conn::Error::BudgetWire {
                        retained: self.budget.wire_len(),
                        additional: usize::from(capacity.additional),
                        limit: self.budget.wire_limit(),
                    }
                }
                error => error.into(),
            })?;
        Ok(Prepared {
            feedback,
            budget: self.budget,
        })
    }

    pub(in crate::conn) fn try_ingest(
        self,
        decoder: &mut decoder::Decoder,
        input: &[u8],
        session: &conn::SessionState,
    ) -> Result<qpack::Progress, conn::Error> {
        let limit = self.available(session);
        let (result, growth) = decoder.ingest_limit(self.wire, input, limit);
        self.budget.record(growth);
        result.map_err(conn::Error::QpackEncoderStream)
    }

    pub(in crate::conn) fn try_prepend(self, prefix: u8) -> Result<(), conn::Error> {
        let limit = Self::limit(self.wire, self.budget, 0);
        let feedback = self.wire.try_prefix(prefix, limit)?;
        Prepared {
            feedback,
            budget: self.budget,
        }
        .commit();
        Ok(())
    }
}

const _: () = {
    assert!(size_of::<Feedback<'static>>() == 2 * size_of::<usize>());
    assert!(size_of::<Option<Feedback<'static>>>() == size_of::<Feedback<'static>>());
    assert!(size_of::<Prepared<'static>>() == size_of::<Candidate<'static>>() + size_of::<usize>());
};
