use crate::flow;
use dope_manifold::conn;
use std::{pin, task};

/// all that is still to come of a body or of a part, kept until it is whole
pub(crate) struct Whole<'a, S> {
    from: &'a mut S,
    kept: conn::Kept,
    most: usize,
}

impl<'a, S> Whole<'a, S> {
    /// at most `most` bytes
    pub(super) fn new(from: &'a mut S, most: usize) -> Self {
        Self {
            from,
            kept: conn::Kept::new().until(most),
            most,
        }
    }
}

impl<S: flow::Chunks> dope_fiber::Op for Whole<'_, S> {
    /// `None`: it is longer than that
    type Output = sark::Result<Option<conn::Kept>>;

    fn poll(
        self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Self::Output> {
        let this = self.get_mut();
        loop {
            use std::task::ready;
            let count = ready!(this.from.count(turn))?;
            if count == 0 {
                use std::mem::take;
                return task::Poll::Ready(Ok(Some(take(&mut this.kept))));
            }
            if count > this.most - this.kept.len() {
                return task::Poll::Ready(Ok(None));
            }
            let part = turn.io.input.take(count).unwrap_or_default();
            this.kept.push(turn.seen, &turn.io.input, part);
        }
    }
}
