use crate::manifold::requests::{self, book::Book, entries::live::raw};

impl<
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    const ID: u8,
> Book<'d, A, M, ID>
{
    pub(in crate::manifold) fn next(
        &mut self,
    ) -> Result<Option<raw::Ready<'_, 'd, A, M, ID>>, requests::Error> {
        match self.entries.front() {
            Some(live) => live.select(&mut self.body_credit),
            None => Ok(None),
        }
    }

    pub(in crate::manifold) fn response(
        &mut self,
        id: requests::Id,
    ) -> Result<Option<raw::Reply<'_, 'd, A, M, ID>>, requests::Error> {
        let live = self.entries.identify(id)?;
        Ok(match live.select(&mut self.body_credit) {
            Ok(Some(raw::Ready::Reply(reply))) => Some(reply),
            _ => None,
        })
    }

    pub(in crate::manifold) fn take_task(
        &mut self,
        id: requests::Id,
    ) -> Result<Option<raw::Reply<'_, 'd, A, M, ID>>, requests::Error> {
        Ok(self.response(id)?.and_then(raw::Reply::task))
    }
}
