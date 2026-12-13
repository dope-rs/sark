use std::task::Poll;

use crate::json::Result;
use crate::json::segment::{
    Decode, Document, Layout, Order,
    input::Position,
    scanner::{Stream, plan::Plan},
    state::Pin,
};

pub(in crate::json::segment) struct Prepared<'d, F: Layout> {
    pub(in crate::json::segment) document: Document<'d, F>,
    pub(in crate::json::segment) plan: Option<Plan>,
    pub(in crate::json::segment) stream: Stream,
    pub(in crate::json::segment) retained: usize,
}
impl<'d, F: Layout> Prepared<'d, F> {
    pub(in crate::json::segment) fn step<T: Decode<C, Fields = F>, C: Copy>(
        &mut self,
        budget: usize,
    ) -> Result<Poll<usize>> {
        let declared = F::preparation(T::SCHEMA);
        if self.retained == 0 || declared.is_empty() {
            return Ok(Poll::Ready(budget));
        }
        let mut left = budget;
        if let Some(plan) = &mut self.plan {
            let ordered = F::declaration(T::SCHEMA).order == Order::Ordered;
            let retained = (self.retained < declared.len() && (self.retained == 1 || ordered))
                .then_some(self.retained);
            match plan.try_step(&mut self.document, declared, retained, &mut left)? {
                Poll::Pending => return Ok(Poll::Pending),
                Poll::Ready(false) => return Ok(Poll::Ready(left)),
                Poll::Ready(true) => {
                    self.stream.restart();
                    self.plan = None;
                }
            }
        }
        if left == 0 {
            return Ok(Poll::Pending);
        }
        let end = Position::end(&self.document.input);
        Ok(self
            .stream
            .reap(
                &mut self.document.input,
                &self.document.fields,
                self.retained,
                end,
                Pin::Free,
                &mut left,
            )
            .map(|()| left))
    }
}
