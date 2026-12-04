use core::{convert::Infallible, ops::ControlFlow, ptr::NonNull};
use o3::buffer::{resident, segments, storage::Shared};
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
        machine::{
            ops::state,
            streams::{self, Writer},
        },
        outputs::{self, modes, payloads},
        registry,
    },
    flow,
    frame::{self, layout, numbers},
    stream,
};

/// # Safety
/// The original writer's root loan remains live. The selected DATA belongs to the matching parent.
pub(super) unsafe fn send<
    'd,
    const STAGED: bool,
    const OPTIONAL: bool,
    K: Copy,
    M: life::Mode<K, stream::Key>,
>(
    writer: &mut Writer<
        '_,
        'd,
        impl crate::Role,
        impl rules::Policy,
        impl session::Storage + Into<Shared<resident::State<'d>>>,
        impl rules::Push,
        impl event::Evidence,
    >,
    data: NonNull<segments::raw::Data<'d, (), Infallible>>,
    parent: *mut u8,
    boundary: Boundary,
    owner: &mut owners::Sink<'_, K, M>,
) -> Result<ControlFlow<conn::DataBlock, usize>, conn::Error> {
    let key = writer.key;
    let conn = unsafe { writer.conn.as_mut() };
    unsafe {
        if M::ENABLED {
            write::<STAGED, OPTIONAL, 1, _, _>(
                &mut conn.state,
                &mut conn.egress.outbound,
                key,
                data,
                parent,
                boundary,
                owner,
            )
        } else {
            write::<STAGED, OPTIONAL, 0, _, _>(
                &mut conn.state,
                &mut conn.egress.outbound,
                key,
                data,
                parent,
                boundary,
                owner,
            )
        }
    }
}

/// # Safety
/// parent owns data in Some when OPTIONAL, otherwise in response::raw::Pending::Retained.
/// Its exclusive authority lasts through this call; no reference into it remains.
unsafe fn write<
    'd,
    const STAGED: bool,
    const OPTIONAL: bool,
    const N: usize,
    K: Copy,
    M: life::Mode<K, stream::Key>,
>(
    state: &mut state::State<impl crate::Role>,
    output: &mut outputs::Outbound<'d>,
    key: stream::Key,
    mut data: NonNull<segments::raw::Data<'d, (), Infallible>>,
    parent: *mut u8,
    boundary: Boundary,
    owner: &mut owners::Sink<'_, K, M>,
) -> Result<ControlFlow<conn::DataBlock, usize>, conn::Error> {
    use core::num::NonZero;
    use o3::buffer::{Residency as _, hold::Charge};

    const {
        assert!(N <= 1);
    }
    let (whole, copied, len) = {
        let data = unsafe { data.as_ref() };
        let whole = data.len();
        let copied = STAGED && whole.get() <= payloads::Ledger::MAX_MATERIALIZED_TAIL;
        let len = if copied { data.front().len() } else { whole };
        (whole, copied, len)
    };
    let state::State {
        peer,
        flow,
        active_streams: active,
        ..
    } = state;
    let window = &mut flow.send_window;
    // SAFETY: this writer owns the original root and its admitted live key.
    let mut row = unsafe {
        registry::raw::Transition::selected(&mut active.store, &mut active.send_wakes, key)
    };
    let frame = peer.max_frame_size;
    let record = row.active();
    let send = &mut record.send_window;
    let room = if copied {
        output.room::<modes::Buffered>()
    } else {
        output.room::<modes::Retained>()
    };
    let Some(room) = room
        .and_then(|room| room.checked_sub(frame::HEADER_LEN))
        .and_then(NonZero::new)
    else {
        return Ok(ControlFlow::Break(conn::DataBlock::Egress));
    };
    let debit = match (flow::Pair {
        conn: window,
        stream: send,
    })
    .debit(key, frame, len, room, streams::Limit::QUANTUM.0)
    {
        ControlFlow::Break(block) => return Ok(ControlFlow::Break(block)),
        ControlFlow::Continue(debit) => debit,
    };
    let amount = debit.length().get();
    let written = amount.get();
    let length = numbers::Length::from(debit.length());
    let boundary = if amount == whole {
        boundary
    } else {
        Boundary::More
    };
    let state = &mut record.state;
    let next = state
        .send(stream::Event::Data { boundary })
        .map_err(|error| conn::Error::Transition(key.id(), error))?;

    if copied {
        let mut released;
        if amount == whole {
            released = [Charge::default(); N];
            {
                let data = unsafe { data.as_ref() };
                if N == 1 {
                    let charge = data.charge();
                    for target in &mut released {
                        *target = charge;
                    }
                }
                let first = data.front();
                let (first, second) = unsafe {
                    streams::raw::parts(layout::Parts::new(first.as_ref(), &[]), written)
                };
                let header = layout::Data::wire_header(key.id(), boundary, length);
                output.try_append([&header, first, second])?.commit();
            }
            debit.commit();
            *state = next;
            // SAFETY: this parent selected the live field. Its bytes were
            // committed; no field loan is used after this destruction.
            unsafe {
                data.as_ptr().drop_in_place();
                if OPTIONAL {
                    parent
                        .cast::<Option<segments::raw::Data<'d, (), Infallible>>>()
                        .write(None);
                } else {
                    parent.write(0);
                }
            }
        } else {
            // SAFETY: the same live source supplied whole and its first span.
            // The debit bounds amount by that span, and written < whole.
            let source = unsafe { data.as_mut().cut::<N>(amount) };
            released = source.released();
            let first = source.as_ref().front();
            let (first, second) =
                unsafe { streams::raw::parts(layout::Parts::new(first.as_ref(), &[]), written) };
            let header = layout::Data::wire_header(key.id(), boundary, length);
            output.try_append([&header, first, second])?.commit();
            debit.commit();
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
    let mark;
    if amount == whole {
        let mut charges = [Charge::default(); N];
        resident = {
            let data = unsafe { data.as_ref() };
            if N == 1 && !STAGED {
                let charge = data.charge();
                for target in &mut charges {
                    *target = charge;
                }
                charge.resident_bytes
            } else {
                data.resident()
            }
        };
        acquired = charges;
        output
            .payloads
            .check_charge(resident)
            .map_err(conn::Error::RetainedCharge)?;
        mark = output.head.after(output.bytes.len());
        slot = output
            .payloads
            .try_reserve(u64::from(key.id().into_u32()))
            .map_err(conn::Error::Egress)?;
        // SAFETY: all fallible admissions have succeeded. Move this exact
        // live field to its final vacancy, then publish the parent's absence.
        unsafe {
            slot.body().write(data.as_ptr().read());
            if OPTIONAL {
                parent
                    .cast::<Option<segments::raw::Data<'d, (), Infallible>>>()
                    .write(None);
            } else {
                parent.write(0);
            }
        }
    } else {
        // SAFETY: the original debit proves 0 < written < whole; data stayed
        // exclusively borrowed and unchanged through both admissions.
        let source = unsafe { data.as_mut().cut::<N>(amount) };
        resident = source.resident();
        output
            .payloads
            .check_charge(resident)
            .map_err(conn::Error::RetainedCharge)?;
        mark = output.head.after(output.bytes.len());
        slot = output
            .payloads
            .try_reserve(u64::from(key.id().into_u32()))
            .map_err(conn::Error::Egress)?;
        acquired = if STAGED {
            source.split()
        } else {
            source.charges()
        };
        // SAFETY: the vacant output field is disjoint from the source loan.
        // Every failure in write leaves this field uninitialized.
        source
            .write(unsafe { slot.body() })
            .map_err(conn::Error::Segments)?;
    }
    let header = layout::Data::wire_header(key.id(), boundary, length);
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
            amount,
            resident,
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
