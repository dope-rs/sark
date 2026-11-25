use crate::exchange::dispatch::Prepared;

pub(crate) enum Admit<S, D, R> {
    Stream(S),
    Dial(D),
    Wait(Prepared<R>),
}
