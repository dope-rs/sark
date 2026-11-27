use core::iter;

use sark_grpc::{
    Status,
    client::{
        call::{bidi, unary},
        session,
    },
    metadata::Metadata,
};

pub trait Open<'scope> {
    fn try_open(&mut self, count: usize) -> Result<Vec<bidi::Stream<'scope>>, Status>;
    fn try_unary(
        &mut self,
        count: usize,
    ) -> Result<Vec<unary::Handle<'scope>>, Status>;
    fn try_requests(
        &mut self,
        count: usize,
    ) -> Result<Vec<unary::Handle<'scope>>, Status>;
}

impl<'scope> Open<'scope> for session::Session<'scope, '_> {
    fn try_open(&mut self, count: usize) -> Result<Vec<bidi::Stream<'scope>>, Status> {
        iter::repeat_with(|| self.open_bidi(b"/svc/Method", None, &Metadata::new()))
            .take(count)
            .collect()
    }

    fn try_unary(
        &mut self,
        count: usize,
    ) -> Result<Vec<unary::Handle<'scope>>, Status> {
        iter::repeat_with(|| {
            let stream = self.open_request(b"/svc/Method", None, &Metadata::new())?;
            self.finish(stream)
        })
        .take(count)
        .collect()
    }

    fn try_requests(
        &mut self,
        count: usize,
    ) -> Result<Vec<unary::Handle<'scope>>, Status> {
        let mut calls = Vec::with_capacity(count);
        while calls.len() < count {
            calls.push(self.start_raw(b"/svc/Method", None, &Metadata::new(), b"request")?);
        }
        Ok(calls)
    }
}
