use o3::buffer::pool;

pub(super) struct Buffer<'a, 'p> {
    body: &'a [u8],
    pool: &'p pool::Pool,
}

impl<'a, 'p> Buffer<'a, 'p> {
    pub(super) fn new(body: &'a [u8], pool: &'p pool::Pool) -> Self {
        Self { body, pool }
    }
}

impl<'a> AsRef<[u8]> for Buffer<'a, '_> {
    fn as_ref(&self) -> &'a [u8] {
        self.body
    }
}

mod raw {
    use super::Buffer;
    use sark_core::{life::session, manifold::stream::Boundary};
    use sark_h2::{conn, stream};
    use crate::{Reason, client::state::output::{Pending, RequestBody}, message};

    impl RequestBody for Buffer<'_, '_> {
        fn try_send<'d, C: session::Storage + o3::buffer::raw::Convert<o3::buffer::resident::Shared<'d>>>(
            &mut self,
            conn: &mut crate::client::state::Connection<'d, C>,
            key: stream::Key,
            header: &[u8; message::HEADER_LEN],
            boundary: Boundary,
        ) -> Result<conn::DataOutcome, conn::Error> {
            conn.streams().try_to(key, header, self.body, boundary, conn::machine::streams::Limit::QUANTUM)
        }

        unsafe fn into_pending(
            self,
            header: [u8; message::HEADER_LEN],
            _total: usize,
            used: usize,
            boundary: Boundary,
        ) -> Result<Pending, crate::Status> {
            // The sole caller passes zero or H2's committed prefix of these same slices.
            let body = unsafe { self.body.get_unchecked(used.saturating_sub(header.len())..) };
            let pos = used.min(header.len());
            let total = header.len() + body.len();
            let frozen = match self.pool.try_copy(body) {
                Ok(Some(frozen)) => frozen,
                Ok(None) => return Err(crate::Status::new(crate::Code::ResourceExhausted, Reason::PendingRequests)),
                Err(error) => return Err(crate::Status::capacity(Reason::PendingRequestLarge, error)),
            };
            Ok(Pending::message(header, frozen.into_shared(), total, pos, boundary))
        }
    }
}
