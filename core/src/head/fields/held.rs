/// what a kind keeps of a head until the body is there
pub trait Held<S>: Sized {
    const OWNS: bool;

    fn hold(slots: S) -> Option<Self>;
    fn give(self) -> S;
}

impl<S, T, A: Held<S>, B: Held<T>> Held<(S, T)> for (A, B) {
    const OWNS: bool = A::OWNS && B::OWNS;

    fn hold((one, rest): (S, T)) -> Option<Self> {
        Some((A::hold(one)?, B::hold(rest)?))
    }

    fn give(self) -> (S, T) {
        (self.0.give(), self.1.give())
    }
}
