use std::num::NonZero;

use dope_quic::{
    stream::{release, send::Buffer},
    wire::varint,
};
use o3::{
    buffer::{
        hold::{self, evidence},
        storage::inline,
    },
    depot::capacity,
    mem::slot,
};
use output::Payload as _;
use sark_core::manifold::stream::Boundary;
use sark_http::{
    field,
    field::metadata::{block, section::rules},
};

use crate::{
    conn::{
        self, Refusal,
        event::Cancellation,
        io::{
            Prepared,
            prepared::Section,
            write::{self, Entry, Fin, plan::Plan},
        },
        output,
    },
    frame,
    qpack::ledger,
    stream,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Empty,
    Length(varint::Overflow),
    Output(output::Overflow),
}

pub(crate) trait Frame<'d>: Sized {
    fn admit(self) -> Result<(output::WriteCharge, impl Into<output::Content<'d>>), (Error, Self)>;
}

impl<'d> Frame<'d> for Buffer<'d> {
    fn admit(self) -> Result<(output::WriteCharge, impl Into<output::Content<'d>>), (Error, Self)> {
        Data::try_new(self).map(|body| (body.plan.charge(), body))
    }
}

impl<'d> Frame<'d> for &inline::Bytes {
    fn admit(self) -> Result<(output::WriteCharge, impl Into<output::Content<'d>>), (Error, Self)> {
        Ok((output::WriteCharge::new(self.len(), 0), self))
    }
}

impl<'d> From<Data<'d>> for output::Content<'d> {
    fn from(body: Data<'d>) -> Self {
        body.plan.into_content()
    }
}

/// A nonempty DATA frame with validated wire and retention charges.
#[must_use = "validated DATA is invisible until committed"]
pub struct Data<'d> {
    pub(in crate::conn) plan: Plan<Buffer<'d>>,
}

impl<'d> Data<'d> {
    pub fn try_new(body: Buffer<'d>) -> Result<Self, (Error, Buffer<'d>)> {
        let charge = body.measure();
        let Some(length) = NonZero::new(charge.wire_bytes) else {
            return Err((Error::Empty, body));
        };
        let length = match varint::VarInt::try_from(length) {
            Ok(length) => length,
            Err(error) => return Err((Error::Length(error), body)),
        };
        let plan = match Plan::try_measured(length, body, charge) {
            Ok(plan) => plan,
            Err(rejected) => {
                let (body, error) = rejected.into_parts();
                return Err((Error::Output(error), body));
            }
        };
        Ok(Self { plan })
    }
}

/// Ordinary response owners whose initial QPACK references remain unpublished.
pub struct Pending<'d, I> {
    pub(super) initial: I,
    pub(super) fields: Entry<'d>,
    pub(super) trailing: Option<Entry<'d>>,
    pub(super) charge: output::WriteCharge,
    pub(super) section: Option<ledger::Deferred>,
}

impl<'d, I> Pending<'d, I> {
    pub(crate) fn discard<P: rules::Policy, A: rules::Push, H: block::Initial>(
        owner: slot::Occupied<'_, Self>,
        reply: Reply<'_, 'd, P, A, H>,
        target: (stream::Target, Option<Cancellation>),
    ) {
        let (target, cancel) = target;
        if cancel.is_none() && owner.section.is_some() {
            reply
                .conn
                .qpack
                .qpack_encoder
                .cancel(target.stream_id().get());
        }
        drop(owner);
    }
}

pub(crate) fn try_data<'d, T: output::Payload<'d>>(data: T) -> Result<Plan<T>, (conn::Error, T)> {
    let charge = data.measure();
    let length = match varint::VarInt::try_from(charge.wire_bytes) {
        Ok(length) => length,
        Err(error) => return Err((conn::Error::Length(error), data)),
    };
    Plan::try_measured(length, data, charge).map_err(|rejected| {
        let (data, error) = rejected.into_parts();
        (conn::Error::Output(error), data)
    })
}

/// Exclusive capability for one response admission transaction.
#[repr(transparent)]
pub struct Reply<
    'a,
    'd,
    P: rules::Policy = rules::RetainRaw,
    A: rules::Push = rules::RejectPush,
    H: block::Initial = block::Response,
> {
    conn: &'a mut conn::Connection<'d, P, A, H>,
}

impl<'a, 'd, P: rules::Policy, A: rules::Push, H: block::Initial> Reply<'a, 'd, P, A, H> {
    pub(in crate::conn) const fn new(conn: &'a mut conn::Connection<'d, P, A, H>) -> Self {
        Self { conn }
    }

    pub fn finish(self, target: impl Into<stream::Target>) -> Result<(), Refusal> {
        self.conn.queues.enqueue::<false>(target.into(), Fin)
    }

    /// Admits one data chunk, returning the same owners when refused. The payload
    /// type carries its own extent proof: a nonempty `segments::Nonempty` is
    /// consumed exactly like any other payload.
    pub fn send<T: output::Payload<'d>>(
        self,
        target: impl Into<stream::Target>,
        data: T,
        boundary: Boundary,
    ) -> Result<hold::Charge, (Refusal, T)> {
        let plan = try_data(data).map_err(|(error, data)| (Refusal::Fatal(error), data))?;
        match self.send_with::<evidence::On, _>(target.into(), (plan, boundary)) {
            Ok([charge]) => Ok(charge),
            Err((error, (plan, _))) => Err((error, plan.into_payload())),
        }
    }

    pub(crate) fn send_with<M: release::Mode, T: write::Stage<'d>>(
        self,
        target: stream::Target,
        input: T,
    ) -> Result<M::Projection, (Refusal, T)> {
        let conn = self.conn;
        let charge = input.charge();
        conn.queues
            .try_write::<M, _, 1, false>(
                [(target, input)],
                Ok(charge),
                output::WriteCharge::default(),
            )
            .map_err(|rejected| {
                let ([(_, input)], error) = rejected.into_parts();
                (error, input)
            })
    }
}

impl<'a, 'd, P: rules::Policy, A: rules::Push> Reply<'a, 'd, P, A, block::Plan> {
    pub fn prepare<'out, S: field::Source>(
        self,
        target: impl Into<stream::Target>,
        fields: S,
        output: slot::Vacant<'out, Prepared<'a, 'd>>,
    ) -> Result<slot::Occupied<'out, Prepared<'a, 'd>>, conn::Error> {
        let conn = self.conn;
        let target = target.into();
        let capacity = capacity::Count::new((conn.qpack.qpack_encoder.maximum() / 32) as u32);
        let (fields, _) = Section::frame(
            target,
            frame::TYPE_HEADERS,
            None,
            &mut conn.qpack.qpack_encoder,
            conn.settings.peer_settings.as_ref(),
            fields,
        )?;
        Ok(output.insert(Prepared::new(
            fields,
            &mut conn.queues,
            conn.session.qpack_encoder,
            &mut conn.qpack.pending_encoder,
            capacity,
        )))
    }
}

const _: () =
    assert!(core::mem::size_of::<Reply<'static, 'static>>() == core::mem::size_of::<usize>());
