use sark_core::body::{self, credit};

use crate::manifold::requests;

pub(in crate::manifold) enum Reset {
    Missing,
    Cancelled,
}

pub(in crate::manifold) enum Termination<E> {
    Retained,
    Removed,
    Completed(Result<(), E>),
    InputFinished,
    Deferred,
    Cancelled,
}

pub(in crate::manifold) enum Error {
    Request(requests::Error),
    Release {
        body: body::Error,
        release: credit::Error,
    },
}

pub(in crate::manifold) enum Stop<T> {
    Ignored,
    Exchange(usize),
    Task(T),
}

