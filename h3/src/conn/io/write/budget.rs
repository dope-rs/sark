use o3::depot::array::Index;

use crate::{conn, conn::output, qpack};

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

    pub(in crate::conn) fn try_add(
        self,
        left: output::WriteCharge,
        right: output::WriteCharge,
    ) -> Result<output::WriteCharge, conn::Error> {
        left.try_add(right).map_err(|error| match (self, error) {
            (Self::Regular, output::Overflow::Wire { left, right }) => {
                conn::Error::BatchRegularWire { left, right }
            }
            (Self::Regular, output::Overflow::Resident { left, right }) => {
                conn::Error::BatchRegularResident { left, right }
            }
            (Self::Critical, output::Overflow::Wire { left, right }) => {
                conn::Error::BatchCriticalWire { left, right }
            }
            (Self::Critical, output::Overflow::Resident { left, right }) => {
                conn::Error::BatchCriticalResident { left, right }
            }
        })
    }

    fn admit(
        self,
        retained: output::WriteCharge,
        regular: output::WriteCharge,
        critical: output::WriteCharge,
        limit: output::WriteCharge,
    ) -> Result<output::WriteCharge, conn::Error> {
        let wire = Self::total(
            retained.wire_bytes,
            regular.wire_bytes,
            critical.wire_bytes,
            limit.wire_bytes,
        )
        .map_err(|(retained, added)| {
            let limit = limit.wire_bytes;
            match self {
                Self::Regular => conn::Error::BudgetRegularWire {
                    retained,
                    additional: added,
                    limit,
                },
                Self::Critical => conn::Error::BudgetWire {
                    retained,
                    additional: added,
                    limit,
                },
            }
        })?;
        let resident = Self::total(
            retained.resident_bytes,
            regular.resident_bytes,
            critical.resident_bytes,
            limit.resident_bytes,
        )
        .map_err(|(retained, added)| {
            let limit = limit.resident_bytes;
            match self {
                Self::Regular => conn::Error::BudgetRegularResident {
                    retained,
                    additional: added,
                    limit,
                },
                Self::Critical => conn::Error::BudgetResident {
                    retained,
                    additional: added,
                    limit,
                },
            }
        })?;
        Ok(output::WriteCharge::new(wire, resident))
    }

    fn total(
        retained: usize,
        regular: usize,
        critical: usize,
        limit: usize,
    ) -> Result<usize, (usize, usize)> {
        let subtotal = retained.checked_add(regular).ok_or((retained, regular))?;
        let total = subtotal.checked_add(critical).ok_or((subtotal, critical))?;
        if total > limit {
            return Err((retained, total - retained));
        }
        Ok(total)
    }
}

pub(super) struct Change<'a> {
    budget: &'a mut WriteBudget,
    retained: output::WriteCharge,
    regular: output::WriteCharge,
}

impl Change<'_> {
    pub(super) fn commit(self) {
        self.budget.retained = self.retained;
        self.budget.regular = self.regular;
    }
}

pub(crate) struct WriteBudget {
    retained: output::WriteCharge,
    regular: output::WriteCharge,
    limit: output::WriteCharge,
    regular_limit: output::WriteCharge,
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

    pub(super) fn try_reserve(
        &mut self,
        regular: output::WriteCharge,
        critical: output::WriteCharge,
    ) -> Result<Change<'_>, conn::Error> {
        let retained = WriteClass::Critical.admit(self.retained, regular, critical, self.limit)?;
        let next = WriteClass::Regular.admit(
            self.regular,
            regular,
            output::WriteCharge::default(),
            self.regular_limit,
        )?;
        Ok(Change {
            budget: self,
            retained,
            regular: next,
        })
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
