use crate::run;
use dope::timer;
use dope_manifold::io;
use std::marker;

/// how long a connection of `S` may take for what it does
pub struct Limits<S>(marker::PhantomData<fn(S)>);

impl<S: run::Server> io::Pace for Limits<S> {
    const IDLE: timer::Span = <S::Policy as run::Policy>::IDLE;
    const READ: timer::Span = <S::Policy as run::Policy>::READ;
    const WAIT: timer::Span = <S::Policy as run::Policy>::TIMEOUT;
    const SEND: timer::Span = <S::Policy as run::Policy>::SEND;
}
