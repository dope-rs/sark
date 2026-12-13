use o3::depot::array::Index;
use sark_core::route::fault::Full;

use crate::{
    conn,
    conn::{Refusal, output},
    qpack,
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum WriteClass {
    Regular,
    Critical,
}

impl WriteClass {
    pub(crate) const fn lane(self) -> Index<2> {
        match self {
            Self::Regular => Index::at::<0>(),
            Self::Critical => Index::at::<1>(),
        }
    }

    pub(in crate::conn::io) fn admit(
        self,
        retained: output::WriteCharge,
        regular: output::WriteCharge,
        critical: output::WriteCharge,
        limit: output::WriteCharge,
    ) -> Result<output::WriteCharge, Refusal> {
        let wire = self.total::<true>(
            retained.wire_bytes,
            regular.wire_bytes,
            critical.wire_bytes,
            limit.wire_bytes,
        )?;
        let resident = self.total::<false>(
            retained.resident_bytes,
            regular.resident_bytes,
            critical.resident_bytes,
            limit.resident_bytes,
        )?;
        Ok(output::WriteCharge::new(wire, resident))
    }

    fn total<const WIRE: bool>(
        self,
        retained: usize,
        regular: usize,
        critical: usize,
        limit: usize,
    ) -> Result<usize, Refusal> {
        let (used, added, wait) = match retained.checked_add(regular) {
            None => (retained, regular, false),
            Some(subtotal) => match subtotal.checked_add(critical) {
                None => (subtotal, critical, false),
                Some(total) if total <= limit => return Ok(total),
                Some(total) => {
                    let added = total - retained;
                    (retained, added, added <= limit)
                }
            },
        };
        let full = Full { used, added, limit };
        let error = match (self, WIRE) {
            (Self::Regular, true) => conn::Error::BudgetRegularWire(full),
            (Self::Regular, false) => conn::Error::BudgetRegularResident(full),
            (Self::Critical, true) => conn::Error::BudgetWire(full),
            (Self::Critical, false) => conn::Error::BudgetResident(full),
        };
        Err(Refusal::capacity(error, wait))
    }
}

pub(crate) struct WriteBudget {
    pub(in crate::conn::io) retained: output::WriteCharge,
    pub(in crate::conn::io) regular: output::WriteCharge,
    pub(in crate::conn::io) limit: output::WriteCharge,
    pub(in crate::conn) regular_limit: output::WriteCharge,
}

impl WriteBudget {
    const MAX_CRITICAL_RESERVE: usize = 64 * 1024;

    pub(in crate::conn) const fn new(wire: usize, resident: usize) -> Self {
        Self {
            retained: output::WriteCharge::new(0, 0),
            regular: output::WriteCharge::new(0, 0),
            limit: output::WriteCharge::new(wire, resident),
            regular_limit: output::WriteCharge::new(
                super::regular_limit(wire, Self::MAX_CRITICAL_RESERVE),
                super::regular_limit(resident, Self::MAX_CRITICAL_RESERVE),
            ),
        }
    }

    /// Refused owners remain outside the queued-write budget. Both dimensions
    /// must fit independently before a later admission can make progress.
    pub(in crate::conn) fn check(
        &self,
        charge: output::WriteCharge,
        class: WriteClass,
    ) -> Result<(), conn::Error> {
        let limit = match class {
            WriteClass::Regular => self.regular_limit,
            WriteClass::Critical => self.limit,
        };
        let zero = output::WriteCharge::default();
        class.admit(zero, charge, zero, limit)?;
        Ok(())
    }

    pub(super) fn record(&mut self, growth: qpack::Growth) {
        self.retained.wire_bytes += growth.bytes();
    }

    pub(crate) fn release(&mut self, class: WriteClass, charge: output::WriteCharge) {
        self.retained.wire_bytes -= charge.wire_bytes;
        self.retained.resident_bytes -= charge.resident_bytes;
        if class == WriteClass::Regular {
            self.regular.wire_bytes -= charge.wire_bytes;
            self.regular.resident_bytes -= charge.resident_bytes;
        }
    }

    pub(in crate::conn) const fn wire_len(&self) -> usize {
        self.retained.wire_bytes
    }

    pub(super) const fn wire_limit(&self) -> usize {
        self.limit.wire_bytes
    }

    pub(in crate::conn) const fn resident_len(&self) -> usize {
        self.retained.resident_bytes
    }

    pub(super) fn wire_left(&self) -> usize {
        self.limit.wire_bytes - self.retained.wire_bytes
    }
}

const _: () = assert!(core::mem::size_of::<WriteBudget>() == 8 * core::mem::size_of::<usize>());
