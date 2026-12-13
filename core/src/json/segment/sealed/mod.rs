use std::{
    convert::Infallible,
    mem,
    num::NonZero,
    ops::ControlFlow,
    task::{Poll, ready},
};

use o3::{
    alloc::{self, Global},
    base::Either,
    buffer::{self, segments, storage, write},
    mem::Rejected,
};

use crate::json::{
    self, Error, parsing,
    segment::{
        self, Decode, Document, Layout, Materialize, PushError, Release,
        input::{Input, Position, Split},
        scanner::{self, Prepared, Released, Scanning},
        state,
    },
};

mod input;
mod table;
pub(super) use table::{Selection, Table};

pub(super) enum Job<E> {
    Run(E),
    Release(E),
}

pub(super) enum Phase<'d, S, E, F: Layout> {
    Empty,
    Scan(Scanning<'d, F>),
    Preparing(Prepared<'d, F>, E),
    Start(Document<'d, F>, E),
    Build(S, Job<E>),
    Release {
        release: Release<'d, F>,
        error: Option<parsing::Error<'d>>,
    },
}

impl<'d, S, F: Layout> Phase<'d, S, Infallible, F> {
    pub(super) fn close(self) -> Phase<'d, S, (), F> {
        match self {
            Self::Empty => Phase::Empty,
            Self::Scan(scan) => Phase::Scan(scan),
            Self::Release { release, error } => Phase::Release { release, error },
            Self::Preparing(_, end)
            | Self::Start(_, end)
            | Self::Build(_, Job::Run(end) | Job::Release(end)) => match end {},
        }
    }
}

impl<'d, S, E: Copy, F: Layout> Phase<'d, S, E, F> {
    pub(super) fn scanning(input: Input<'d>) -> Self {
        Self::Scan(Scanning {
            input,
            cursor: segment::Cursor::new(),
            object: scanner::Object {
                state: state::State::Leading,
                selection: Selection::default(),
            },
            stream: scanner::Stream::new(),
        })
    }

    pub(super) fn prepare(
        input: Input<'d>,
        table: &mut Selection<F>,
        stream: scanner::Stream,
        end: E,
    ) -> Self {
        Self::Preparing(
            Prepared {
                retained: table.retained(),
                document: Document::new(input, F::take(&mut table.values)),
                plan: Some(scanner::Plan::default()),
                stream,
            },
            end,
        )
    }

    pub(super) fn release<T>(&mut self, budget: &mut usize) -> Poll<()>
    where
        S: Materialize<'d, T>,
    {
        loop {
            let release = match self {
                Self::Empty => return Poll::Ready(()),
                Self::Scan(scan) => scan.release(),
                Self::Preparing(prepared, _) => prepared.document.take().release(),
                Self::Start(document, _) => document.take().release(),
                Self::Build(state, job) => {
                    let (Job::Run(end) | Job::Release(end)) = job;
                    *job = Job::Release(*end);
                    ready!(state.release(budget));
                    break;
                }
                Self::Release { release, .. } => {
                    ready!(release.retire(budget));
                    break;
                }
            };
            *self = Self::Release {
                release,
                error: None,
            };
        }
        *self = Self::Empty;
        Poll::Ready(())
    }

    pub(super) fn poll<T, C: Copy, W: Copy>(
        &mut self,
        budget: NonZero<usize>,
        boundary: ControlFlow<E, W>,
        context: C,
        credit: &mut Released,
    ) -> Poll<segment::Progress<'d, E, T, W>>
    where
        T: Decode<C, State<'d> = S, Fields = F>,
        S: Materialize<'d, T>,
    {
        let mut left = budget.get();
        let mut work = budget;
        loop {
            let scan = match self {
                Phase::Empty => return Poll::Pending,
                Phase::Build(state, Job::Release(_)) => {
                    if Materialize::release(state, &mut left).is_ready() {
                        *self = Phase::Empty;
                    }
                    return Poll::Pending;
                }
                Phase::Release { release, error } => {
                    if release.drain(&mut left, credit).is_pending() {
                        return Poll::Pending;
                    }
                    let error = error.take();
                    *self = Phase::Empty;
                    return match error {
                        Some(error) => Poll::Ready(Err(error)),
                        None => Poll::Pending,
                    };
                }
                Phase::Build(state, Job::Run(end)) => {
                    let result = ready!(state.step(work));
                    let end = *end;
                    *self = Phase::Empty;
                    return Poll::Ready(Ok(ControlFlow::Break((end, result?))));
                }
                Phase::Start(document, end) => {
                    *self = Phase::Build(T::start(document.take(), context), Job::Run(*end));
                    continue;
                }
                Phase::Preparing(prepared, end) => {
                    let progress = prepared.step::<T, C>(left);
                    credit.append(prepared.stream.drain());
                    match progress {
                        Ok(Poll::Pending) => return Poll::Pending,
                        Err(error) => {
                            *self = Phase::Release {
                                release: prepared.document.take().release(),
                                error: Some(error.into()),
                            };
                            return Poll::Pending;
                        }
                        Ok(Poll::Ready(rest)) => {
                            let end = *end;
                            let document = prepared.document.take();
                            let Some(rest) = NonZero::new(rest) else {
                                *self = Phase::Start(document, end);
                                return Poll::Pending;
                            };
                            *self = Phase::Build(T::start(document, context), Job::Run(end));
                            work = rest;
                        }
                    }
                    continue;
                }
                Phase::Scan(scan) => scan,
            };
            match scan.step(F::declaration(T::SCHEMA), budget, boundary) {
                Ok(Poll::Ready((ControlFlow::Break(end), rest))) => {
                    *self = Self::prepare(
                        mem::replace(&mut scan.input, Input::empty()),
                        &mut scan.object.selection,
                        mem::replace(&mut scan.stream, scanner::Stream::new()),
                        end,
                    );
                    left = rest;
                }
                Ok(Poll::Pending) => {
                    credit.append(scan.stream.drain());
                    return Poll::Pending;
                }
                Ok(Poll::Ready((ControlFlow::Continue(wait), _))) => {
                    credit.append(scan.stream.drain());
                    return Poll::Ready(Ok(ControlFlow::Continue(wait)));
                }
                Err(error) => {
                    credit.append(scan.stream.drain());
                    *self = Phase::Release {
                        release: scan.release(),
                        error: Some(error.into()),
                    };
                    return Poll::Pending;
                }
            }
        }
    }
}

pub(super) fn try_new<'d, I: Copy, R: Copy>(
    source: segments::raw::Data<'d, I, R>,
) -> Result<Input<'d>, alloc::Error> {
    let (_, count, parts) = source.measure::<false>();
    let parts = parts.get() as usize;
    let extra = count.get() as usize - parts;
    let mut input = Input {
        parts: Global.try_vec(parts)?,
        extra: Global.try_vec(extra)?,
        ..Input::empty()
    };
    input::extend(&mut input, Some(source));
    Ok(input)
}

pub(super) fn push<'d, I: Copy, R: Copy>(
    table: &mut Input<'d>,
    source: Option<segments::raw::Data<'d, I, R>>,
) -> Result<(), Rejected<Option<segments::raw::Data<'d, I, R>>, PushError>> {
    let Some(source) = source else {
        return Ok(());
    };
    let (_, count, parts) = source.measure::<false>();
    if let Err(error) = input::reserve(table, source.len(), count, parts) {
        return Err(Rejected::new(Some(source), error));
    }
    input::extend(table, Some(source));
    Ok(())
}

pub(super) fn push_page<'a, 'd, N: buffer::raw::Length>(
    table: &mut Input<'d>,
    input: segments::raw::Page<'a, 'd, N>,
) -> Result<(), Rejected<segments::raw::Page<'a, 'd, N>, PushError>> {
    let &(bytes, count, parts) = input.as_parts().1;
    if let Err(error) = input::reserve(table, bytes, count, parts) {
        return Err(Rejected::new(input, error));
    }
    let ((source, last), _) = input.into_parts();
    input::extend(table, source);
    match last {
        Either::Left(owner) => input::plain(table, owner.into_storage()),
        Either::Right(input) => {
            let (owner, spans) = input.into_parts();
            let (first, rest) = spans.split_first();
            let extent = |&(start, end): &(N, N)| {
                let start = start.into_usize();
                (start as u32, (end.into_usize() - start) as u32)
            };
            let start = table.len;
            let spans = input::write_spans(table, extent(first), rest.iter().map(extent));
            input::group(table, owner, spans, start);
        }
    }
    Ok(())
}

pub(super) fn transfer<'d>(
    split: &mut Split<'d>,
    source: &Input<'d>,
    budget: &mut usize,
) -> json::Result<bool> {
    while split.next != split.end && *budget != 0 {
        input::append(split, source)?;
        *budget -= 1;
    }
    Ok(split.next == split.end)
}

pub(super) fn copy<'a>(
    mut position: Position,
    input: &'a Input<'_>,
    mut bytes: &'a [u8],
    len: NonZero<usize>,
) -> json::Result<storage::Shared> {
    use write::Sink as _;

    let mut output = Vec::new();
    let mut target = write::Staged::try_grow(&mut output, len.get()).map_err(Error::Allocation)?;
    loop {
        let room = target.capacity() - target.len();
        let take = room.min(bytes.len());
        target
            .write_slice(&bytes[..take])
            .map_err(Error::OutputLength)?;
        if take == room {
            break;
        }
        let (view, last) = position.tail(input, 0).ok_or(Error::Invalid)?;
        bytes = view.as_slice();
        position = position.next(last);
    }
    target.commit();
    storage::Shared::try_from(&mut output).map_err(Error::Exhausted)
}
