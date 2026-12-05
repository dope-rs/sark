mod parts;
pub(crate) mod raw;
mod receive;
pub(crate) mod schedule;
pub(in crate::conn) mod stream;
pub mod wait;

use parts::Parts;
pub use receive::Receive;

use crate::conn::{self, io::write::Credit};
use o3::depot::queue::ring;

pub(in crate::conn) fn try_event<E>(
    events: &mut ring::Fifo<E>,
) -> Result<ring::Vacant<'_, ring::Fifo<E>>, conn::Error> {
    let len = events.len();
    let capacity = events.capacity();
    match events.vacant() {
        Some(vacancy) => Ok(vacancy),
        None => Err(conn::Error::EventCapacity { len, capacity }),
    }
}

pub(in crate::conn) fn try_credit(
    credits: &mut ring::Fifo<(Credit, usize)>,
) -> Result<ring::Vacant<'_, ring::Fifo<(Credit, usize)>>, conn::Error> {
    let len = credits.len();
    let capacity = credits.capacity();
    match credits.vacant() {
        Some(vacancy) => Ok(vacancy),
        None => Err(conn::Error::CreditCapacity { len, capacity }),
    }
}
