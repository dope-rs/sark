mod deadline;
pub use deadline::Deadline;
mod end;
mod output;
mod terminal;

pub use end::End;
pub use output::Output;
pub use terminal::Terminal;

use crate::{
    conn::Install,
    server::{response, task::run},
};
use o3::{
    depot::{map::keyed::exact::phase, queue::indexed::lanes::entry},
    mem::slot,
};
use sark_core::manifold::task::response::State;
use std::{convert::Infallible, mem};

type Row<'row, I, const N: usize, Stage> = entry::raw::Slot<'row, crate::Key, I, N, Stage>;

fn render<'d, I: run::Incoming<'d>, const HEAD: bool>(head: response::Head<'d>) -> I {
    if HEAD {
        I::head(head)
    } else {
        I::body(head.pending, head.state)
    }
}

pub trait Source<'p, 'd, I: run::Incoming<'d>, const TAGGED: bool>: Finish {
    type Local;

    fn head<'a, const N: usize>(
        row: &'a mut Row<'_, I, N, Self>,
        local: &'a mut Self::Local,
    ) -> &'a mut response::Head<'d>;

    fn pending<'a, const N: usize, const FROM_HEAD: bool>(
        row: &'a mut Row<'_, I, N, Self>,
        local: &'a mut Self::Local,
    ) -> &'a mut response::Pending<'d>;

    fn retain<'r, const N: usize, const HEAD: bool, const FROM_HEAD: bool>(
        row: Row<'r, I, N, Self>,
        local: Self::Local,
    ) -> Row<'r, I, N, phase::Occupied>;
}

impl<'p, 'd: 'p, I: run::Incoming<'d>, Stage: Finish> Source<'p, 'd, I, false> for Stage {
    type Local = slot::Occupied<'p, response::Head<'d>>;

    fn head<'a, const N: usize>(
        _: &'a mut Row<'_, I, N, Self>,
        head: &'a mut Self::Local,
    ) -> &'a mut response::Head<'d> {
        head.get_mut()
    }

    fn pending<'a, const N: usize, const FROM_HEAD: bool>(
        _: &'a mut Row<'_, I, N, Self>,
        head: &'a mut Self::Local,
    ) -> &'a mut response::Pending<'d> {
        &mut head.get_mut().pending
    }

    fn retain<'r, const N: usize, const HEAD: bool, const FROM_HEAD: bool>(
        row: Row<'r, I, N, Self>,
        head: Self::Local,
    ) -> Row<'r, I, N, phase::Occupied> {
        Self::store::<_, N, HEAD>(row, head.into_inner())
    }
}

impl<'d, I: run::Incoming<'d>> Source<'_, 'd, I, true> for phase::Occupied {
    type Local = ();

    fn head<'a, const N: usize>(
        row: &'a mut Row<'_, I, N, Self>,
        _: &'a mut (),
    ) -> &'a mut response::Head<'d> {
        row.get_mut().head_mut()
    }

    fn pending<'a, const N: usize, const FROM_HEAD: bool>(
        row: &'a mut Row<'_, I, N, Self>,
        _: &'a mut (),
    ) -> &'a mut response::Pending<'d> {
        let input = row.get_mut();
        if FROM_HEAD {
            &mut input.head_mut().pending
        } else {
            input.body_mut().0
        }
    }

    fn retain<'r, const N: usize, const HEAD: bool, const FROM_HEAD: bool>(
        mut row: Row<'r, I, N, Self>,
        _: (),
    ) -> Row<'r, I, N, phase::Occupied> {
        if !HEAD && FROM_HEAD {
            let head = row.get_mut().head_mut();
            let pending = mem::take(&mut head.pending);
            let state = mem::replace(&mut head.state, State::Streaming);
            *row.get_mut() = I::body(pending, state);
        }
        row
    }
}

pub trait Finish: entry::raw::Phase {
    const FRESH: bool;

    fn store<'r, 'd, I: run::Incoming<'d>, const N: usize, const HEAD: bool>(
        row: Row<'r, I, N, Self>,
        head: response::Head<'d>,
    ) -> Row<'r, I, N, phase::Occupied>;

    fn retire<I, T, const N: usize>(row: Row<'_, I, N, Self>, payload: T);
}

impl Finish for phase::Occupied {
    const FRESH: bool = false;

    fn store<'r, 'd, I: run::Incoming<'d>, const N: usize, const HEAD: bool>(
        mut row: Row<'r, I, N, Self>,
        head: response::Head<'d>,
    ) -> Row<'r, I, N, phase::Occupied> {
        *row.get_mut() = render::<_, HEAD>(head);
        row
    }

    fn retire<I, T, const N: usize>(row: Row<'_, I, N, Self>, payload: T) {
        row.retire();
        drop(payload);
    }
}

impl Finish for phase::Vacant {
    const FRESH: bool = true;

    fn retire<I, T, const N: usize>(_: Row<'_, I, N, Self>, payload: T) {
        drop(payload);
    }

    fn store<'r, 'd, I: run::Incoming<'d>, const N: usize, const HEAD: bool>(
        row: Row<'r, I, N, Self>,
        head: response::Head<'d>,
    ) -> Row<'r, I, N, phase::Occupied> {
        row.insert(render::<_, HEAD>(head))
    }
}

pub trait Stored<'d, C: Copy> {
    type Stream: End<'d, C>;
    fn into_stream(self) -> Result<Option<Self::Stream>, Install>;
}
impl<'d, C: Copy> Stored<'d, C> for Option<(Infallible, Infallible)> {
    type Stream = Infallible;
    fn into_stream(self) -> Result<Option<Infallible>, Install> {
        Ok(None)
    }
}
impl<'d, C: Copy, T: End<'d, C>> Stored<'d, C> for Result<Option<T>, Install> {
    type Stream = T;
    fn into_stream(self) -> Result<Option<T>, Install> {
        self
    }
}
