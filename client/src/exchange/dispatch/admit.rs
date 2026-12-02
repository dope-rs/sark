use crate::exchange::request::Encoded;

pub(crate) enum Admit<S, D, R> {
    Stream(S),
    Dial(D, Encoded),
    Wait((R, Encoded)),
}
