use crate::body::{buffered, credit::{self, Loan}, ingress, receive};

impl<S, O: credit::Origin> Loan<&mut buffered::State<S>, O> {
    pub const fn max_body(&self) -> usize {
        self.value.max_body()
    }

    pub fn try_push<'d, D: receive::Data<'d, Storage = S>, E: credit::Evidence>(
        &mut self,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: E,
        input: D,
        rmax: credit::Limits,
        cmax: credit::Limits,
    ) -> buffered::Push<D, D::Error> {
        let turn = ingress::Turn::from_account(&mut self.value.state, ledger.amount(), event);
        buffered::receive::try_push(turn, &mut self.value.storage, input, rmax, cmax)
    }
}
