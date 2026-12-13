use core::mem;
use std::{num::NonZero, rc::Rc};

use dope::{
    core::driver::{
        schedule::clock,
        settings::{self, claim, claim::Claim, demands::slots, errors},
    },
    core::{control, executor},
};
use dope_quic::{
    conn::stream,
    errors::Code,
    runtime::{endpoint, endpoint::client, receive, routing},
    wire::stream::Id,
};
use sark_h3::{
    frame,
    manifold::{self, server::startup::Plan},
};

use crate::common::h3::{
    Client, Host,
    apps::{StoragePlan, cancel_stream, stop_stream},
    proof::{
        CancelAction, DIALER, Dispatch, Failure, LISTENER, Metric, Readiness, Shared,
        connection_key,
    },
};

#[pin_project::pin_project]
#[derive(dope_gen::Application)]
#[dispatcher(driver = 'd)]
#[coordinate]
pub(crate) struct AsyncRuntime<'a, 'd, S> {
    #[pin]
    #[app]
    pub(crate) server: S,
    #[pin]
    #[app(control)]
    pub(crate) client: Host<'d, DIALER, Client<'a>>,
    #[dispatcher(schedule)]
    pub(crate) deadline: clock::Deadline<'d>,
}

impl<'a, 'd, S> AsyncRuntime<'a, 'd, S>
where
    S: executor::raw::App<'d>,
{
    fn coordinate(this: async_runtime_coord::Fields<'_, 'a, 'd, S>) -> control::Flow {
        let proof = Rc::clone(&this.client.handler().proof);
        match Self::try_step(this, &proof) {
            Ok(flow) => flow,
            Err(error) => {
                proof.fail(error);
                control::Flow::Idle
            }
        }
    }

    fn try_step(
        mut this: async_runtime_coord::Fields<'_, 'a, 'd, S>,
        proof: &Shared<'a>,
    ) -> Result<control::Flow, Failure> {
        {
            let mut proof = proof.write()?;
            if proof.is_cancelled() {
                proof.replies.finished[0] = true;
                proof.stop_done();
            }
        }
        let clock = this.step.clock();
        let now = clock.now();
        if this.deadline.is_due(now) {
            return Err(Failure::Scenario("H3 async runtime timed out".to_owned()));
        }
        let connects = mem::take(&mut proof.write()?.network.connect);
        for connect in connects {
            let handle = this
                .client
                .connect(
                    clock.now(),
                    connect.peer,
                    &connect.authority,
                    connect.params,
                    connect.initial_dcid,
                )
                .map_err(Failure::Connect)?;
            let index = usize::try_from(handle.index()).map_err(Failure::Index)?;
            if index != connect.slot {
                return Err(Failure::Counter(
                    Metric::ConnectionOrder,
                    index,
                    connect.slot,
                ));
            }
        }
        let cancel = {
            let proof = proof.read()?;
            if let Some(cancel) = proof.cancel.request
                && !proof.cancel.issued
                && match cancel.readiness {
                    Readiness::Retained(slot) => {
                        proof.facts.rows[0].tasks.pending
                            && proof.facts.rows[slot].credit.reserved_bytes > 0
                    }
                    Readiness::Parked => {
                        let response = &proof.facts.rows[0].response;
                        proof.stream.polls.get() >= 5
                            && !response.staging.is_empty()
                            && !response.transport.is_empty()
                    }
                    _ => proof.cancel.ready,
                }
            {
                proof
                    .replies
                    .streams
                    .first()
                    .copied()
                    .flatten()
                    .map(|(conn, stream)| {
                        (
                            conn,
                            cancel.action,
                            stream,
                            proof.network.protocol.qpack.decoder.table_bytes != 0,
                        )
                    })
            } else {
                None
            }
        };
        if let Some((target, action, stream, dec_open)) = cancel {
            let Some(handle) = this.client.sole() else {
                return Err(Failure::Scenario(
                    "cancellation target connection is no longer active".to_owned(),
                ));
            };
            if connection_key(handle) != target {
                return Err(Failure::Scenario(
                    "cancellation target connection identity changed".to_owned(),
                ));
            }
            this.client.connections(clock.now()).run(handle, |conn| {
                let (_, mut conn) = conn.map_err(Failure::Access)?;
                let result = match action {
                    CancelAction::RequestCancelled => {
                        cancel_stream(&mut conn, stream, frame::ErrorCode::RequestCancelled)
                    }
                    CancelAction::StopSending => {
                        stop_stream(&mut conn, stream, frame::ErrorCode::RequestCancelled)
                    }
                    CancelAction::Qpack
                    | CancelAction::QpackLateInsert
                    | CancelAction::QpackAcknowledgment
                    | CancelAction::QpackIncrement => {
                        use sark_h3::qpack::stream::Instruction;

                        let mut wire = Vec::new();
                        let decoder = if dec_open {
                            conn.registry()
                                .resolve_send(
                                    Id::new(6)
                                        .ok_or(stream::Error::InvalidStream)
                                        .map_err(Failure::Stream)?,
                                )
                                .map_err(Failure::Stream)?
                        } else {
                            wire.push(frame::STREAM_TYPE_QPACK_DECODER.get() as u8);
                            conn.sender().open_uni().map_err(Failure::Stream)?
                        };
                        let inst = match action {
                            CancelAction::QpackAcknowledgment => {
                                Instruction::SectionAcknowledgment {
                                    stream_id: stream.get(),
                                }
                            }
                            CancelAction::QpackIncrement => Instruction::InsertCountIncrement {
                                increment: NonZero::<u64>::MIN,
                            },
                            _ => Instruction::StreamCancellation {
                                stream_id: stream.get(),
                            },
                        };
                        inst.try_encode(&mut wire).map_err(Failure::Allocation)?;
                        conn.sender().send(decoder, &wire)
                    }
                    CancelAction::KeyClose => {
                        conn.close(Code::ZERO, b"public H3 cancellation proof".to_vec());
                        Ok(())
                    }
                };
                result.map_err(Failure::Stream)
            })?;
            proof.write()?.cancel.issued = true;
        }
        let followup = {
            let proof = proof.read()?;
            if proof.cancel.followup {
                None
            } else if proof.is_cancelled()
                && let Some(cancel) = proof.cancel.request
                && let Readiness::Retained(slot) = cancel.readiness
            {
                Some(Dispatch::Tail(slot))
            } else if proof.is_cancelled()
                && proof.cancel.feedback != Some(0)
                && proof
                    .requests
                    .iter()
                    .any(|request| request.dispatch == Dispatch::AfterCancellation)
            {
                Some(Dispatch::AfterCancellation)
            } else if proof.has_failed()
                && proof
                    .requests
                    .iter()
                    .any(|request| request.dispatch == Dispatch::AfterFailure)
            {
                Some(Dispatch::AfterFailure)
            } else if proof.replies.finished[0]
                && proof
                    .requests
                    .iter()
                    .any(|request| request.dispatch == Dispatch::AfterResponse)
            {
                Some(Dispatch::AfterResponse)
            } else {
                None
            }
        };
        let mut credit = false;
        if let Some(dispatch) = followup {
            let Some(handle) = this.client.sole() else {
                return Err(Failure::Scenario(
                    "follow-up target connection is no longer active".to_owned(),
                ));
            };
            this.client.connections(clock.now()).run(handle, |conn| {
                let (link, mut net) = conn.map_err(Failure::Access)?;
                match link.try_send(proof, &mut net, dispatch) {
                    Ok(()) => {}
                    Err(Failure::Flush(manifold::Error::QuicStream(stream::Error::PeerLimit)))
                        if dispatch == Dispatch::AfterResponse =>
                    {
                        credit = true;
                        return Ok(());
                    }
                    Err(error) => {
                        proof.fail(error);
                        return Ok(());
                    }
                }
                match proof.write() {
                    Ok(mut proof) => proof.cancel.followup = true,
                    Err(error) => proof.fail(error),
                }
                Ok::<(), Failure>(())
            })?;
        }
        let pending = {
            let mut proof = proof.write()?;
            if proof.is_cancelled() {
                proof.replies.finished[0] = true;
                proof.stop_done();
            }
            proof.cancel.request.is_some() && !proof.network.failures.done.get()
        };
        Ok(if pending || credit {
            control::Flow::More
        } else {
            control::Flow::Idle
        })
    }
}

pub(crate) struct RunPlan<'g, 'a, Q: routing::LocalRoute, P> {
    pub(crate) plan: Plan<'g, LISTENER, receive::Retained, Q>,
    pub(crate) storage: StoragePlan,
    pub(crate) proof: Rc<Shared<'a>>,
    pub(crate) client: client::Plan<DIALER>,
    pub(crate) reservation: P,
    pub(crate) task_capacity: slots::Slots,
}

impl<'g, Q: routing::LocalRoute, P> settings::Resource for RunPlan<'g, '_, Q, P> {
    type Domains = (
        <Plan<'g, LISTENER, receive::Retained, Q> as settings::Resource>::Domains,
        <endpoint::Plan<DIALER, receive::Copied> as settings::Resource>::Domains,
    );

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        let needs = self.plan.include_in(needs)?;
        let needs = self.client.as_ref().include_in(needs)?;
        needs.include(
            Claim::new(settings::Routes::EMPTY).schedule(settings::Schedule::new(
                self.task_capacity,
                self.task_capacity,
            )),
        )
    }
}
