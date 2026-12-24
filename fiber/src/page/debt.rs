use dope_manifold::conn;

/// the loan for the values of a page, with a place for it only where they may own memory: `N` is 1 then, else 0
pub struct Debt<const N: usize>([Option<conn::Loan>; N]);

impl<const N: usize> Debt<N> {
    pub fn set(&mut self, mut loan: Option<conn::Loan>) {
        for place in &mut self.0 {
            *place = loan.take();
        }
    }
}

impl<const N: usize> Default for Debt<N> {
    fn default() -> Self {
        Self([const { None }; N])
    }
}
