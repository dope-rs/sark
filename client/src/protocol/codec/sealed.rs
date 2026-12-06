use std::mem::MaybeUninit;

use o3::buffer::{self, hold, resident, storage::Shared};
use sark_http::h1::head::{self, response};

use crate::protocol::{Error, codec::Storage};

pub(super) const MAX_RESIDENT_AMPLIFICATION: usize = 2;
const RESPONSE: hold::Policy = hold::Policy::new(4 * 1024, MAX_RESIDENT_AMPLIFICATION);

pub(super) fn scan<R: buffer::raw::Source>(
    storage: &mut Storage<R>,
) -> Result<Option<response::Parts>, Error> {
    let Some(head) = storage.head.take() else {
        return if storage.source.as_ref().is_empty() {
            Ok(None)
        } else {
            Err(Error::UnsolicitedResponse)
        };
    };
    // SAFETY: the ingress owner only appends while this scanner is live.
    // Destructive edits reset the scanner before the source changes.
    match unsafe { head.scan_from(storage.source.as_ref()) } {
        Ok((_, Some(parts))) => Ok(Some(parts)),
        Ok((head, None)) => {
            storage.head = Some(head);
            Ok(None)
        }
        Err(head::ParseError::Boundary(error)) => Err(Error::HeadLimit(error)),
        Err(error) => Err(Error::Head(error)),
    }
}

pub(super) fn retain<'d, R: hold::raw::Retain<'d>>(
    view: buffer::View<'_, R>,
    budget: &resident::Budget<'d>,
) -> Result<Shared<resident::State<'d>>, Error> {
    let mut owner = MaybeUninit::uninit();
    if RESPONSE.can_share(view.len(), &view) {
        R::try_retain(view, budget, &mut owner)
    } else {
        R::try_copy(view, budget, &mut owner)
    }
    .map_err(Error::Retention)?;
    // SAFETY: both Retain operations initialize this place exactly once on success.
    Ok(unsafe { owner.assume_init() })
}
