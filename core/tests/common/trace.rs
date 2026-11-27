use sark_core::body::credit;

#[derive(Default)]
pub struct Trace {
    pub changes: Vec<credit::Mutation>,
}

impl credit::Evidence for Trace {
    type Change = credit::Mutation;

    fn record(&mut self, change: credit::Mutation) {
        self.changes.push(change);
    }
}

