use core::marker::PhantomData;

use crate::{
    body::{self, admit, credit, Ready},
    manifold::stream::Boundary,
    route::TaskBuild,
};

pub(crate) mod raw;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error<E> {
    LengthMismatch,
    Credit(credit::Error),
    Build(E),
    Release { build: E, error: credit::Error },
}

#[repr(u8)]
pub(in crate::body) enum State<B, T> {
    Building(B),
    Ready(T),
}

pub struct Construction<'d, B: TaskBuild<'d>> {
    pub(in crate::body) state: State<B, B::Output>,
    lifetime: PhantomData<&'d ()>,
}

pub(in crate::body) enum Progress<'a, B, E> {
    NeedInput { released: credit::Amount },
    Pending { released: credit::Amount },
    Built { ready: Ready<&'a mut B>, released: credit::Amount },
    Ready(Ready<&'a mut B>),
    Failed { error: E, released: credit::Amount },
}

impl<'d, B: TaskBuild<'d>> Construction<'d, B> {
    pub const fn new(build: B) -> Self {
        Self { state: State::Building(build), lifetime: PhantomData }
    }

    pub(in crate::body) fn finish_input<const ALLOW_FINISHED: bool>(
        &mut self,
        track: &mut admit::Track<Boundary>,
    ) -> Result<(), body::Error> {
        let State::Building(build) = &mut self.state else {
            return Err(body::Error::InputFinished);
        };
        let len = track.try_end::<ALLOW_FINISHED>()?;
        build.finish_input(len);
        Ok(())
    }
}

const _: () = {
    assert!(core::mem::size_of::<Error<u8>>() == 4 * core::mem::size_of::<usize>());
};
