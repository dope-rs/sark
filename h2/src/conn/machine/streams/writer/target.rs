use std::mem::MaybeUninit;

use crate::block::Initial;
use core::{convert::Infallible, num::NonZero, ops::ControlFlow};
use o3::{
    buffer::{
        self, Residency,
        bytes::{bounded::Value, window::reserve},
        hold::Charge,
        resident, segments,
        storage::{self, Shared},
    },
    mem::slot,
};
use sark_core::http::owner::{self, cause, evidence};
use sark_core::{
    life::{self, owners},
    manifold::stream::Boundary,
};

use crate::{
    conn::{
        self,
        machine::streams,
        outputs::{self, payloads},
        registry::record,
    },
    flow,
    frame::{self, numbers},
    stream,
};

type Body<'d> = segments::raw::Data<'d, (), Infallible>;

pub(super) struct Target<'a> {
    pub(super) key: crate::Key,
    record: &'a mut record::Active,
    window: &'a mut flow::Window,
    frame: numbers::Limit,
}

pub(super) fn select<'a, 'd>(
    writer: &'a mut super::Writer<'_, 'd, impl Initial>,
) -> (Target<'a>, &'a mut outputs::Outbound<'d>) {
    let (key, record) = writer.record.parts();
    (
        Target {
            key,
            record,
            window: &mut writer.flow.send_window,
            frame: writer.peer.max_frame_size,
        },
        &mut writer.egress.outbound,
    )
}

impl Target<'_> {
    pub(super) fn buffered<const TRACK: bool, const N: usize, const C: usize>(
        self,
        source: Option<reserve::Pair<'_, '_, N, { frame::HEADER_LEN }, C>>,
        boundary: Boundary,
        max: streams::Limit,
        whole: usize,
    ) -> Result<conn::Sent, conn::Error> {
        let Self {
            key,
            record,
            window,
            frame,
        } = self;
        let Some(slices) = source else {
            return Ok(conn::DataBlock::Egress.into());
        };
        let (debit, grant) = match (flow::Pair {
            conn: window,
            stream: &mut record.send_window,
        })
        .buffered(key, frame, slices, max.0)
        {
            ControlFlow::Break(block) => return Ok(block.into()),
            ControlFlow::Continue(pair) => pair,
        };
        let sent = debit.sent(if TRACK { whole } else { 0 });
        let boundary = debit.boundary(whole, boundary);
        let next = next(key, record.state, boundary)?;
        grant.commit(debit.header(boundary));
        debit.commit();
        record.state = next;
        Ok(sent)
    }
}

pub(in crate::conn::machine::streams) trait Source<'d> {
    fn input(&mut self) -> buffer::raw::Cuttable<'_, 'd>;
    fn release<const N: usize>(self) -> [Charge; N];
    fn account<const STAGED: bool, const N: usize>(&mut self) -> ([Charge; N], usize);
    fn take(self) -> Body<'d>;
}

fn released<const N: usize>(data: &Body<'_>) -> [Charge; N] {
    if N == 1 {
        [*data.write_charge(&mut MaybeUninit::uninit()); N]
    } else {
        [Charge::default(); N]
    }
}

fn acquired<const STAGED: bool, const N: usize>(data: &Body<'_>) -> ([Charge; N], usize) {
    if N == 1 && !STAGED {
        let charge = *data.write_charge(&mut MaybeUninit::uninit());
        ([charge; N], charge.resident)
    } else {
        ([Charge::default(); N], data.resident())
    }
}

impl<'a, 'd, S: slot::Shape> Source<'d>
    for slot::Arm<'a, slot::Leaf<Body<'d>>, u8, &'a mut slot::Sum<S>>
{
    fn input(&mut self) -> buffer::raw::Cuttable<'_, 'd> {
        self.get_mut().into()
    }

    fn release<const N: usize>(self) -> [Charge; N] {
        released(&self.withdraw())
    }

    fn account<const STAGED: bool, const N: usize>(&mut self) -> ([Charge; N], usize) {
        acquired::<STAGED, N>(self.get_mut())
    }

    fn take(self) -> Body<'d> {
        self.withdraw().into_inner()
    }
}

impl<'d> Source<'d> for slot::Occupied<'_, Body<'d>, (), slot::Tagged> {
    fn input(&mut self) -> buffer::raw::Cuttable<'_, 'd> {
        self.get_mut().into()
    }

    fn release<const N: usize>(self) -> [Charge; N] {
        let charge = released(self.get());
        self.clear();
        charge
    }

    fn account<const STAGED: bool, const N: usize>(&mut self) -> ([Charge; N], usize) {
        acquired::<STAGED, N>(self.get())
    }

    fn take(self) -> Body<'d> {
        self.take().0
    }
}

fn next(
    key: crate::Key,
    state: stream::State,
    boundary: Boundary,
) -> Result<stream::State, conn::Error> {
    state
        .send(stream::Event::Data { boundary })
        .map_err(|error| conn::Error::Transition(key.id(), error))
}

pub(super) fn prefixed(
    writer: &mut super::Writer<'_, '_, impl Initial>,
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
    let (target, output) = select(writer);
    let Target {
        key,
        record,
        window,
        frame,
    } = target;
    let debit = match (flow::Pair {
        conn: window,
        stream: &mut record.send_window,
    })
    .debit_up_to(key, frame, total, output.data_room(), max.0)
    {
        ControlFlow::Break(block) => return Ok(ControlFlow::Break(block)),
        ControlFlow::Continue(debit) => debit,
    };
    let written = debit.length().into_usize();
    let boundary = debit.boundary(total, boundary);
    let next = next(key, record.state, boundary)?;
    let head = written.min(prefix.len());
    let used = written - head;
    let resident = Charge::from_owner(used, body.resident()).resident;
    let mark = output.head.after(output.bytes.len());
    let slot = output.payloads.reserve_data(key, resident)?;
    let header = debit.header(boundary);
    let inline = Value::prefix(&prefix[..head]);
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

pub(in crate::conn::machine::streams) fn send<
    'd,
    const STAGED: bool,
    K: Copy,
    M: life::Mode<K, crate::Key>,
>(
    writer: &mut super::Writer<'_, 'd, impl Initial>,
    source: impl Source<'d>,
    boundary: Boundary,
    owner: &mut owners::Sink<'_, K, M>,
) -> Result<conn::Sent, conn::Error> {
    if M::ENABLED {
        write::<STAGED, 1, _, _>(writer, source, boundary, owner)
    } else {
        write::<STAGED, 0, _, _>(writer, source, boundary, owner)
    }
}

fn write<'d, const STAGED: bool, const N: usize, K: Copy, M: life::Mode<K, crate::Key>>(
    writer: &mut super::Writer<'_, 'd, impl Initial>,
    mut source: impl Source<'d>,
    boundary: Boundary,
    owner: &mut owners::Sink<'_, K, M>,
) -> Result<conn::Sent, conn::Error> {
    let (target, output) = select(writer);
    let input = source.input();
    let whole = input.whole();
    if STAGED && whole.get() <= payloads::Ledger::MAX_MATERIALIZED_TAIL {
        let key = target.key;
        let first = input.source().front();
        let sent = target.buffered::<true, _, _>(
            output.paired([first.as_ref(), &[]]),
            boundary,
            streams::Limit::QUANTUM,
            whole.get(),
        )?;
        let Some(amount) = NonZero::new(sent.bytes) else {
            return Ok(sent);
        };
        let released = if let Some(part) = input.cut_before::<N>(amount) {
            let released = part.released();
            part.discard();
            released
        } else {
            source.release::<N>()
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

    let Target {
        key,
        record,
        window,
        frame,
    } = target;
    let room = output.data_room();
    let debit = match (flow::Pair {
        conn: window,
        stream: &mut record.send_window,
    })
    .debit(key, frame, whole, room, streams::Limit::QUANTUM.0)
    {
        ControlFlow::Break(block) => return Ok(block.into()),
        ControlFlow::Continue(debit) => debit,
    };
    let amount = debit.length().get();
    let sent = debit.sent(whole.get());
    let boundary = debit.boundary(whole.get(), boundary);
    let state = &mut record.state;
    let next = next(key, *state, boundary)?;

    let mark = output.head.after(output.bytes.len());
    let (acquired, resident, slot, body) = if let Some(part) = input.cut_before::<N>(amount) {
        let resident = part.resident();
        let slot = output.payloads.reserve_data(key, resident)?;
        let acquired = if STAGED { part.split() } else { part.charges() };
        let mut place = MaybeUninit::uninit();
        let body = part
            .write(slot::Vacant::new(&mut place))
            .map_err(conn::Error::Segments)?
            .into_inner();
        (acquired, resident, slot, body)
    } else {
        let (acquired, resident) = source.account::<STAGED, N>();
        let slot = output.payloads.reserve_data(key, resident)?;
        (acquired, resident, slot, source.take())
    };
    let header = debit.header(boundary);
    slot.data(
        mark,
        header,
        Value::prefix(&[]),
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
