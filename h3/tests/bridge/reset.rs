use crate::common::conn::native::{CODE, Native};
use dope::core::{control::Project, driver::schedule::clock};
use dope_quic::{conn::stream::resident, wire::stream::Direction};
use sark_h3::conn::{
    event::{Event, Origin},
    io::Step,
};
use std::ops::ControlFlow;

#[test]
fn preserves_first_terminal() {
    super::assert_pair::<true>(0x71);
}

pub(super) enum Phase {
    Open,
    Stop(resident::Local),
    Stopped(resident::Local),
    Ack(resident::Local),
}

impl Phase {
    pub(super) fn advance<'s, 'd: 's>(
        &mut self,
        mut ends: <Native<'d> as Project<'d>>::View<'s>,
        now: clock::Moment<'d>,
    ) -> ControlFlow<()> {
        let client = ends.client.sole().expect("native client");
        let server = ends.server.sole().expect("native server");
        *self = match *self {
            Self::Open => Self::Stop(ends.client.connections(now).run(client, |link| {
                let (_, mut quic) = link.expect("client scope");
                let handle = quic.sender().open_handle(Direction::Uni).expect("peer uni");
                assert!(matches!(
                    handle.try_release(&mut quic),
                    Ok(resident::Release::Vacant)
                ));
                let send = quic
                    .registry()
                    .resolve_send(handle.id())
                    .expect("peer send");
                quic.sender().send(send, &[0x21]).expect("first STREAM");
                handle.local()
            })),
            Self::Stop(original) => {
                let Some((id, key)) = ends.server.handler().first else {
                    return ControlFlow::Continue(());
                };
                let key = key.expect("native Readable generation");
                ends.server.connections(now).run(server, |link| {
                    let (_, mut quic) = link.expect("server pre-admission stop");
                    let handle = quic
                        .registry()
                        .handle_key(key)
                        .expect("first STREAM resident");
                    assert!(matches!(
                        handle.try_release(&mut quic),
                        Ok(resident::Release::Vacant)
                    ));
                    let recv = quic.registry().resolve_recv(id).expect("peer receiver");
                    quic.sender().stop(recv, CODE).expect("peer STOP_SENDING");
                });
                Self::Stopped(original)
            }
            Self::Stopped(original) => {
                let Some((id, code, key)) = ends.client.handler().terminal else {
                    return ControlFlow::Continue(());
                };
                assert_eq!(id, original.id());
                assert_eq!(key, Some(original.key()));
                assert_eq!(code, CODE);
                Self::Ack(original)
            }
            Self::Ack(original) => {
                let pending = ends.client.connections(now).run(client, |link| {
                    let (_, quic) = link.expect("client ACK scope");
                    assert!(quic.view().output().lifecycle.state.is_ready());
                    quic.view()
                        .try_stopped(original.id())
                        .expect("stopped sender")
                });
                if let Some(code) = pending {
                    assert_eq!(code, CODE);
                    return ControlFlow::Continue(());
                }
                let Some((id, code, key)) = ends.server.handler().terminal else {
                    return ControlFlow::Continue(());
                };
                assert_eq!(Some((id, key)), ends.server.handler().first);
                assert_eq!(code, CODE);
                let key = key.expect("native Reset generation");
                ends.server.connections(now).run(server, |link| {
                    let (h3, mut quic) = link.expect("server consume scope");
                    assert!(quic.view().output().lifecycle.state.is_ready());
                    assert!(quic.registry().handle_key(key).is_some());
                    let event = h3
                        .ingress()
                        .consume(&mut quic, |event| {
                            matches!(
                                event,
                                Event::Reset {
                                    stream_id: seen,
                                    error_code: code,
                                    origin: Origin::Transport,
                                    ..
                                } if *seen == id && *code == CODE
                            )
                        })
                        .expect("later-scope reset");
                    assert!(matches!(event, Step::Item(true)));
                    assert!(matches!(
                        h3.ingress()
                            .consume(&mut quic, Event::completion)
                            .expect("empty after reset"),
                        Step::Idle
                    ));
                    assert!(quic.registry().handle_key(key).is_none());
                });
                ends.client.connections(now).run(client, |link| {
                    let (h3, mut quic) = link.expect("client consume scope");
                    assert!(quic.registry().handle_key(original.key()).is_some());
                    let event = h3
                        .ingress()
                        .consume(&mut quic, |event| {
                            matches!(
                                event,
                                Event::Stopped {
                                    stream_id: seen,
                                    error_code: code,
                                    origin: Origin::Transport
                                } if *seen == original.id() && *code == CODE
                            )
                        })
                        .expect("later-scope stopped");
                    assert!(matches!(event, Step::Item(true)));
                    assert!(matches!(
                        h3.ingress()
                            .consume(&mut quic, Event::completion)
                            .expect("empty after stopped"),
                        Step::Idle
                    ));
                    assert!(quic.registry().handle_key(original.key()).is_none());
                });
                assert_eq!(ends.server.handler().terminals, 1);
                assert_eq!(ends.client.handler().terminals, 1);
                return ControlFlow::Break(());
            }
        };
        ControlFlow::Continue(())
    }
}
