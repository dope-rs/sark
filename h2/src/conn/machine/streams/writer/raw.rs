use crate::block::Initial;
use core::{
    convert::Infallible,
    num::NonZero,
    ops::ControlFlow,
    ptr::{self, NonNull},
};
use o3::buffer::{
    self, Residency,
    hold::Charge,
    resident, segments,
    storage::{self, Shared},
};
use sark_core::{
    life::{self, owners, session},
    manifold::stream::Boundary,
};
use sark_http::{
    field::metadata::section::rules,
    owner::{self, cause, evidence},
};

use crate::{
    conn::{
        self, event,
        machine::streams,
        outputs::{self, modes, payloads},
        registry::{self, record},
    },
    flow,
    frame::{layout, numbers},
    server::response,
    stream,
};

type Body<'d> = segments::raw::Data<'d, (), Infallible>;

pub(in crate::conn::machine::streams) struct Target<'a, 'd> {
    pub(super) key: stream::Key,
    pub(super) record: &'a mut record::Active,
    pub(super) window: &'a mut flow::Window,
    pub(super) frame: numbers::Limit,
    pub(super) output: &'a mut outputs::Outbound<'d>,
}

impl<'a, 'd, R, F, C, A, E> From<&'a mut super::Writer<'_, 'd, R, F, C, A, E>> for Target<'a, 'd>
where
    R: Initial,
    F: rules::Policy,
    C: session::Storage + Into<Shared<resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    fn from(writer: &'a mut super::Writer<'_, 'd, R, F, C, A, E>) -> Self {
        let conn = &mut *writer.conn;
        let streams = &mut conn.state.active_streams;
        // SAFETY: the writer admitted this active key and exclusively holds the connection.
        let row = unsafe {
            registry::raw::Transition::selected(
                &mut streams.store,
                &mut streams.send_wakes,
                writer.key,
            )
        };
        Self {
            key: writer.key,
            record: row.into_active(),
            window: &mut conn.state.flow.send_window,
            frame: conn.state.peer.max_frame_size,
            output: &mut conn.egress.outbound,
        }
    }
}

pub(super) fn pending<'d, const STAGED: bool, K: Copy, M, R, F, C, A, E>(
    writer: &mut super::Writer<'_, 'd, R, F, C, A, E>,
    pending: &mut response::raw::Pending<'d>,
    boundary: Boundary,
    owner: &mut owners::Sink<'_, K, M>,
) -> Result<ControlFlow<conn::DataBlock, usize>, conn::Error>
where
    M: life::Mode<K, stream::Key>,
    R: Initial,
    F: rules::Policy,
    C: session::Storage + Into<Shared<resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    use crate::server::response::raw::Pending;

    let parent = ptr::from_mut(pending);
    // SAFETY: both the field selection and its eventual parent update derive from this loan.
    match unsafe { &mut *parent } {
        Pending::Empty => Ok(ControlFlow::Continue(0)),
        Pending::Retained(data) => unsafe {
            send::<STAGED, false, _, _>(
                writer.into(),
                NonNull::from(data),
                parent.cast(),
                boundary,
                owner,
            )
        },
        Pending::Inline(body) => {
            let key = writer.key;
            let bytes = layout::Parts::new(body.as_slice(), &[]);
            let outcome = parts(writer.into(), bytes, boundary, streams::Limit::QUANTUM)?;
            if let ControlFlow::Continue(written) = outcome {
                body.advance(written);
                if M::ENABLED {
                    owner.apply(owner::Effect::new(
                        key,
                        Charge::from_commit(written, 0, 0),
                        owner::Change::StagingReleased(cause::Staging::Buffered),
                    ));
                    owner.copied(
                        key,
                        evidence::Copy {
                            read: written,
                            written,
                            cause: evidence::Cause::Framed,
                        },
                    );
                }
                if body.len() == 0 {
                    unsafe { *parent = Pending::Empty };
                }
            }
            Ok(outcome)
        }
    }
}

struct Source<'d, const OPTIONAL: bool> {
    data: NonNull<Body<'d>>,
    parent: *mut u8,
}

impl<'d, const OPTIONAL: bool> Source<'d, OPTIONAL> {
    fn get(&self) -> &Body<'d> {
        // SAFETY: send selected this live field under the exclusive parent loan.
        unsafe { self.data.as_ref() }
    }

    /// # Safety
    /// The selected body was moved out or dropped under this same loan.
    unsafe fn empty(self) {
        if OPTIONAL {
            unsafe { self.parent.cast::<Option<Body<'d>>>().write(None) };
        } else {
            // SAFETY: Pending has repr(u8) and Empty has discriminant zero.
            unsafe { self.parent.write(0) };
        }
    }
}

fn next(
    key: stream::Key,
    state: stream::State,
    boundary: Boundary,
) -> Result<stream::State, conn::Error> {
    state
        .send(stream::Event::Data { boundary })
        .map_err(|error| conn::Error::Transition(key.id(), error))
}

/// # Safety
/// This unchanged output supplied the debit's buffered room, and the
/// admitted length is within these two original source slices.
unsafe fn buffered<T: Copy>(
    output: &mut outputs::Outbound<'_>,
    boundary: Boundary,
    debit: flow::Debit<'_, T>,
    parts: layout::Parts<'_>,
) where
    numbers::Length<T>: Into<numbers::Length>,
{
    let header = debit.header(boundary);
    let written = Into::<numbers::Length>::into(debit.length()).into_usize();
    let split = written.min(parts.first.len());
    // SAFETY: the debit covers no more than the two admitted slices.
    let (first, second) = unsafe {
        (
            parts.first.get_unchecked(..split),
            parts.second.get_unchecked(..written - split),
        )
    };
    // SAFETY: the debit retained room for this header and payload outside both
    // reservations. The source slices do not alias the ring on either side of wrap.
    unsafe { output.bytes.extend([&header, first, second]) };
    debit.commit();
}

pub(super) fn parts(
    target: Target<'_, '_>,
    parts: layout::Parts<'_>,
    boundary: Boundary,
    max: streams::Limit,
) -> Result<ControlFlow<conn::DataBlock, usize>, conn::Error> {
    let len = parts.first.len() + parts.second.len();
    let Target {
        key,
        record,
        window,
        frame,
        output,
    } = target;
    let debit = match (flow::Pair {
        conn: window,
        stream: &mut record.send_window,
    })
    .debit_up_to(
        key,
        frame,
        len,
        output.data_room::<modes::Buffered>(),
        max.0,
    ) {
        ControlFlow::Break(block) => return Ok(ControlFlow::Break(block)),
        ControlFlow::Continue(debit) => debit,
    };
    let written = debit.length().into_usize();
    let boundary = debit.boundary(len, boundary);
    let next = next(key, record.state, boundary)?;
    // SAFETY: this debit bounded both source slices and the exact output.
    unsafe { buffered(output, boundary, debit, parts) };
    record.state = next;
    Ok(ControlFlow::Continue(written))
}

pub(super) fn prefixed(
    target: Target<'_, '_>,
    prefix: &[u8],
    body: buffer::raw::Input<&mut Shared, (usize, usize)>,
    boundary: Boundary,
) -> Result<ControlFlow<conn::DataBlock, usize>, conn::Error> {
    let total = prefix.len() + body.as_parts().1.1;
    let max = if prefix.len() > payloads::INLINE_PREFIX {
        streams::Limit(NonZero::<usize>::MIN.saturating_add(payloads::INLINE_PREFIX - 1))
    } else {
        streams::Limit::QUANTUM
    };
    let Target {
        key,
        record,
        window,
        frame,
        output,
    } = target;
    let debit = match (flow::Pair {
        conn: window,
        stream: &mut record.send_window,
    })
    .debit_up_to(
        key,
        frame,
        total,
        output.data_room::<modes::Retained>(),
        max.0,
    ) {
        ControlFlow::Break(block) => return Ok(ControlFlow::Break(block)),
        ControlFlow::Continue(debit) => debit,
    };
    let written = debit.length().into_usize();
    let boundary = debit.boundary(total, boundary);
    let next = next(key, record.state, boundary)?;
    let head = written.min(prefix.len());
    let used = written - head;
    let resident = Charge::from_owner(used, body.resident()).resident_bytes;
    let mark = output.head.after(output.bytes.len());
    let mut slot = output.payloads.reserve_data(key, resident)?;
    let header = debit.header(boundary);
    let inline = payloads::Inline::prefix(prefix, head);
    match body.try_prefix(used).map_err(conn::Error::Retain)? {
        Some(body) => {
            let body_len = body.len();
            let run = storage::NonEmpty::<Shared<resident::State<'_>>>::from(body);
            slot.body().write(Body::from(run));
            let credit = debit.reserve();
            record.state = next;
            unsafe { slot.publish_data(mark, header, inline, credit, [(body_len, resident)]) };
        }
        None => {
            let credit = debit.reserve();
            record.state = next;
            unsafe { slot.publish_data(mark, header, inline, credit, []) };
        }
    }
    Ok(ControlFlow::Continue(written))
}

/// # Safety
/// The two pointers select the same exclusively owned Retained or Some field.
pub(in crate::conn::machine::streams) unsafe fn send<
    'd,
    const STAGED: bool,
    const OPTIONAL: bool,
    K: Copy,
    M: life::Mode<K, stream::Key>,
>(
    target: Target<'_, 'd>,
    data: NonNull<Body<'d>>,
    parent: *mut u8,
    boundary: Boundary,
    owner: &mut owners::Sink<'_, K, M>,
) -> Result<ControlFlow<conn::DataBlock, usize>, conn::Error> {
    let source = Source { data, parent };
    if M::ENABLED {
        write::<STAGED, OPTIONAL, 1, _, _>(target, source, boundary, owner)
    } else {
        write::<STAGED, OPTIONAL, 0, _, _>(target, source, boundary, owner)
    }
}

fn write<
    'd,
    const STAGED: bool,
    const OPTIONAL: bool,
    const N: usize,
    K: Copy,
    M: life::Mode<K, stream::Key>,
>(
    target: Target<'_, 'd>,
    mut source: Source<'d, OPTIONAL>,
    boundary: Boundary,
    owner: &mut owners::Sink<'_, K, M>,
) -> Result<ControlFlow<conn::DataBlock, usize>, conn::Error> {
    const {
        assert!(N <= 1);
    }
    let (whole, copied, len) = {
        let data = source.get();
        let whole = data.len();
        let copied = STAGED && whole.get() <= payloads::Ledger::MAX_MATERIALIZED_TAIL;
        let len = if copied { data.front().len() } else { whole };
        (whole, copied, len)
    };
    let Target {
        key,
        record,
        window,
        frame,
        output,
    } = target;
    let room = if copied {
        output.data_room::<modes::Buffered>()
    } else {
        output.data_room::<modes::Retained>()
    };
    let debit = match (flow::Pair {
        conn: window,
        stream: &mut record.send_window,
    })
    .debit(key, frame, len, room, streams::Limit::QUANTUM.0)
    {
        ControlFlow::Break(block) => return Ok(ControlFlow::Break(block)),
        ControlFlow::Continue(debit) => debit,
    };
    let amount = debit.length().get();
    let written = amount.get();
    let boundary = debit.boundary(whole.get(), boundary);
    let state = &mut record.state;
    let next = next(key, *state, boundary)?;

    if copied {
        let released;
        if amount == whole {
            {
                let data = source.get();
                released = if N == 1 {
                    [data.charge(); N]
                } else {
                    [Charge::default(); N]
                };
                let first = data.front();
                let parts = layout::Parts::new(first.as_ref(), &[]);
                unsafe { buffered(output, boundary, debit, parts) };
            }
            *state = next;
            // SAFETY: this parent selected the live field. Its bytes were
            // committed; no field loan is used after this destruction.
            unsafe {
                source.data.as_ptr().drop_in_place();
                source.empty();
            }
        } else {
            // SAFETY: the same live source supplied whole and its first span.
            // The debit bounds amount by that span, and written < whole.
            let source = unsafe { source.data.as_mut().cut::<N>(amount) };
            released = source.released();
            let first = source.as_ref().front();
            let parts = layout::Parts::new(first.as_ref(), &[]);
            unsafe { buffered(output, boundary, debit, parts) };
            *state = next;
            source.discard();
        }
        for released in released {
            owner.apply(owner::Effect::new(
                key,
                released,
                owner::Change::StagingReleased(cause::Staging::Buffered),
            ));
            owner.copied(
                key,
                evidence::Copy {
                    read: written,
                    written,
                    cause: evidence::Cause::Framed,
                },
            );
        }
        return Ok(ControlFlow::Continue(written));
    }

    let mut slot;
    let resident;
    let acquired;
    let mark = output.head.after(output.bytes.len());
    if amount == whole {
        let data = source.get();
        (acquired, resident) = if N == 1 && !STAGED {
            let charge = data.charge();
            ([charge; N], charge.resident_bytes)
        } else {
            ([Charge::default(); N], data.resident())
        };
        slot = output.payloads.reserve_data(key, resident)?;
        // SAFETY: all fallible admissions have succeeded. Move this exact
        // live field to its final vacancy, then publish the parent's absence.
        unsafe {
            slot.body().write(source.data.as_ptr().read());
            source.empty();
        }
    } else {
        // SAFETY: the original debit proves 0 < written < whole; data stayed
        // exclusively borrowed and unchanged through both admissions.
        let source = unsafe { source.data.as_mut().cut::<N>(amount) };
        resident = source.resident();
        slot = output.payloads.reserve_data(key, resident)?;
        acquired = if STAGED {
            source.split()
        } else {
            source.charges()
        };
        source.write(slot.body()).map_err(conn::Error::Segments)?;
    }
    let header = debit.header(boundary);
    let credit = debit.reserve();
    *state = next;
    // SAFETY: either branch initialized the final body after exact admission.
    // The same output account and source-derived totals remain borrowed.
    unsafe {
        slot.publish_data(
            mark,
            header,
            payloads::Inline::EMPTY,
            credit,
            [(amount, resident)],
        )
    };
    for acquired in acquired {
        let cause = if STAGED {
            cause::Acquire::Split
        } else {
            cause::Acquire::StreamChunk
        };
        owner.apply(owner::Effect::new(
            key,
            acquired,
            owner::Change::StagingAcquired(cause),
        ));
    }
    Ok(ControlFlow::Continue(written))
}
