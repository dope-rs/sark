use std::mem::MaybeUninit;

use crate::block::Initial;
use core::{
    convert::Infallible,
    num::NonZero,
    ops::ControlFlow,
    ptr::{self, NonNull},
};
use o3::{
    buffer::{
        self, Residency, bytes,
        hold::Charge,
        resident, segments,
        storage::{self, Shared},
    },
    mem::slot,
};
use sark_core::{
    life::{self, owners},
    manifold::stream::Boundary,
};
use sark_http::owner::{self, cause, evidence};

use crate::{
    conn::{
        self, config,
        machine::streams,
        outputs::{self, modes, payloads},
        registry::record,
    },
    flow,
    frame::{layout, numbers},
    server::response,
    stream,
};

type Body<'d> = segments::raw::Data<'d, (), Infallible>;

pub(in crate::conn::machine::streams) fn record<'a, R: Initial, const PREPARED: bool>(
    writer: &'a super::Writer<'_, '_, R, PREPARED>,
) -> &'a record::Active {
    // SAFETY: the exclusive protocol loan keeps this admitted heap slot active.
    unsafe { writer.record.as_ref() }
}

pub(in crate::conn::machine::streams) fn parts<'a, 'd, R: Initial, const PREPARED: bool>(
    writer: &'a mut super::Writer<'_, 'd, R, PREPARED>,
) -> (
    &'a mut outputs::Egress<'d>,
    &'a mut flow::Window,
    &'a config::Settings,
    &'a mut record::Active,
) {
    let state = &mut writer.conn.state;
    // SAFETY: the admitted heap row is disjoint from these protocol fields.
    // Retirement consumes the writer before the slab can reuse its slot.
    let record = unsafe { writer.record.as_mut() };
    (
        &mut writer.conn.egress,
        &mut state.flow.send_window,
        &state.peer,
        record,
    )
}

pub(in crate::conn::machine::streams) struct Target<'a, 'd> {
    pub(in crate::conn::machine::streams) key: stream::Key,
    pub(in crate::conn::machine::streams) record: &'a mut record::Active,
    pub(in crate::conn::machine::streams) window: &'a mut flow::Window,
    pub(super) frame: numbers::Limit,
    pub(in crate::conn::machine::streams) output: &'a mut outputs::Outbound<'d>,
}

impl<'a, 'd, R> From<&'a mut super::Writer<'_, 'd, R>> for Target<'a, 'd>
where
    R: Initial,
{
    fn from(writer: &'a mut super::Writer<'_, 'd, R>) -> Self {
        let key = writer.key;
        let (egress, window, peer, record) = parts(writer);
        Self {
            key,
            record,
            window,
            frame: peer.max_frame_size,
            output: &mut egress.outbound,
        }
    }
}

impl Target<'_, '_> {
    pub(super) fn publish<const TRACK: bool>(
        self,
        source: layout::Parts<'_>,
        boundary: Boundary,
        max: streams::Limit,
    ) -> Result<conn::Sent, conn::Error> {
        let len = source.first.len() + source.second.len();
        let Self {
            key,
            record,
            window,
            frame,
            output,
        } = self;
        let debit = (flow::Pair {
            conn: window,
            stream: &mut record.send_window,
        })
        .debit_up_to(
            key,
            frame,
            len,
            output.data_room::<modes::Buffered>(),
            max.0,
        );
        let debit = match debit {
            ControlFlow::Break(block) => return Ok(block.into()),
            ControlFlow::Continue(debit) => debit,
        };
        let sent = debit.sent(if TRACK { len } else { 0 });
        let boundary = debit.boundary(len, boundary);
        let next = next(key, record.state, boundary)?;
        // SAFETY: the debit covers these disjoint source slices and the output room.
        unsafe { buffered(output, boundary, debit, source) };
        record.state = next;
        Ok(sent)
    }
}

pub(super) fn pending<'d, const STAGED: bool, K: Copy, M, R>(
    writer: &mut super::Writer<'_, 'd, R>,
    pending: &mut response::raw::Pending<'d>,
    boundary: Boundary,
    owner: &mut owners::Sink<'_, K, M>,
) -> Result<conn::Sent, conn::Error>
where
    M: life::Mode<K, stream::Key>,
    R: Initial,
{
    use crate::server::response::raw::Pending;

    let parent = ptr::from_mut(pending);
    // SAFETY: both the field selection and its eventual parent update derive from this loan.
    match unsafe { &mut *parent } {
        Pending::Empty => Ok(conn::Sent::default()),
        Pending::Retained(data) | Pending::Last(data) => unsafe {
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
            let outcome = Target::from(&mut *writer).publish::<true>(
                bytes,
                boundary,
                streams::Limit::QUANTUM,
            )?;
            let written = outcome.bytes;
            if written != 0 {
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
    let slot = output.payloads.reserve_data(key, resident)?;
    let header = debit.header(boundary);
    let inline = bytes::Prefix::new(&prefix[..head]);
    let body = body.try_prefix(used).map_err(conn::Error::Retain)?;
    let credit = debit.reserve();
    record.state = next;
    if let Some(body) = body {
        let run = storage::NonEmpty::<Shared<resident::State<'_>>>::from(body);
        slot.data(mark, header, inline, resident, Body::from(run), credit);
    } else {
        slot.prefix(mark, header, inline, credit);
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
) -> Result<conn::Sent, conn::Error> {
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
) -> Result<conn::Sent, conn::Error> {
    const {
        assert!(N <= 1);
    }
    let data = source.get();
    let whole = data.len();
    let first = (STAGED && whole.get() <= payloads::Ledger::MAX_MATERIALIZED_TAIL)
        .then(|| data.front());
    let len = first.as_ref().map_or(whole, |first| first.len());
    let Target {
        key,
        record,
        window,
        frame,
        output,
    } = target;
    let room = if first.is_some() {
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
        ControlFlow::Break(block) => return Ok(block.into()),
        ControlFlow::Continue(debit) => debit,
    };
    let amount = debit.length().get();
    let sent = debit.sent(whole.get());
    let boundary = debit.boundary(whole.get(), boundary);
    let state = &mut record.state;
    let next = next(key, *state, boundary)?;

    if let Some(first) = first {
        let parts = layout::Parts::new(first.as_ref(), &[]);
        // SAFETY: the debit used the room of this output and the length of this first span.
        unsafe { buffered(output, boundary, debit, parts) };
        *state = next;

        let released = if amount == whole {
            let released = if N == 1 {
                [*data.write_charge(&mut MaybeUninit::uninit()); N]
            } else {
                [Charge::default(); N]
            };
            // SAFETY: this parent selected the live field. Its bytes were
            // committed; no field loan is used after this destruction.
            unsafe {
                source.data.as_ptr().drop_in_place();
                source.empty();
            }
            released
        } else {
            // SAFETY: the same live source supplied whole and its first span.
            // The debit bounds amount by that span, and amount < whole.
            let source = unsafe { source.data.as_mut().cut::<N>(amount) };
            let released = source.released();
            source.discard();
            released
        };
        for released in released {
            owner.apply(owner::Effect::new(
                key,
                released,
                owner::Change::StagingReleased(cause::Staging::Buffered),
            ));
            owner.copied(
                key,
                evidence::Copy {
                    read: sent.bytes,
                    written: sent.bytes,
                    cause: evidence::Cause::Framed,
                },
            );
        }
        return Ok(sent);
    }

    let mark = output.head.after(output.bytes.len());
    let (acquired, resident, slot, body) = if amount == whole {
        let data = source.get();
        let (acquired, resident) = if N == 1 && !STAGED {
            let charge = *data.write_charge(&mut MaybeUninit::uninit());
            ([charge; N], charge.resident_bytes)
        } else {
            ([Charge::default(); N], data.resident())
        };
        let slot = output.payloads.reserve_data(key, resident)?;
        let body = unsafe { source.data.as_ptr().read() };
        unsafe { source.empty() };
        (acquired, resident, slot, body)
    } else {
        let part = unsafe { source.data.as_mut().cut::<N>(amount) };
        let resident = part.resident();
        let slot = output.payloads.reserve_data(key, resident)?;
        let acquired = if STAGED {
            part.split()
        } else {
            part.charges()
        };
        let mut place = MaybeUninit::uninit();
        let body = part
            .write(slot::Vacant::new(&mut place))
            .map_err(conn::Error::Segments)?
            .into_inner();
        (acquired, resident, slot, body)
    };
    let header = debit.header(boundary);
    slot.data(
        mark,
        header,
        bytes::Prefix::new(&[]),
        resident,
        body,
        debit.reserve(),
    );
    *state = next;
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
    Ok(sent)
}

/// # Safety
/// This unchanged output supplied the debit's buffered room, and the
/// admitted length is within these two original source slices.
pub(super) unsafe fn buffered<T: Copy>(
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
