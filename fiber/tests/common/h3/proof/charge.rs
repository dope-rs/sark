use o3::buffer::hold;

use crate::common::h3::proof::{Metric, ledger::Error};

pub(super) fn remove(balance: &mut hold::Charge, charge: hold::Charge) -> Result<(), Error> {
    for (name, value, removed) in [
        (Metric::LogicalBytes, &mut balance.logical, charge.logical),
        (Metric::Owners, &mut balance.owners, charge.owners),
        (
            Metric::ResidentBytes,
            &mut balance.resident,
            charge.resident,
        ),
    ] {
        *value = value
            .checked_sub(removed)
            .ok_or(Error::Remove(name, *value, removed))?;
    }
    Ok(())
}
