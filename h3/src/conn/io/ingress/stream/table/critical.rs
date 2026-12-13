use dope_quic::wire::stream::{Id, Kind};
use o3::depot::map::keyed::inline;

use crate::{
    conn::{
        self, event,
        io::Control,
        io::ingress::{
            receive::Recv,
            stream::{
                push,
                table::{Entry, Ring, State, Uni},
            },
        },
    },
    stream,
};

pub(in crate::conn::io::ingress::stream) struct Unclassified<'a, 'd> {
    entry: inline::Occupied<'a, Entry<'d>>,
    critical: &'a mut CriticalSet<'d>,
    active: usize,
    limit: usize,
}

impl<'a, 'd> Unclassified<'a, 'd> {
    pub(in crate::conn::io::ingress::stream) fn recv(&mut self) -> &mut Recv<'d> {
        &mut self.entry.get_mut().body.recv
    }

    pub(in crate::conn::io::ingress::stream) fn finish(self) -> Uni<'a, 'd> {
        Uni::Local(&mut self.entry.detach().body)
    }

    pub(in crate::conn::io::ingress::stream) fn classify(
        self,
        kind: stream::UniType,
        role: event::Role,
    ) -> Result<Uni<'a, 'd>, conn::Error> {
        if !kind.is_critical() && self.active > self.limit {
            return Err(conn::Error::StreamAdmission {
                stream_id: self.entry.get().id.get(),
                active: self.active,
                capacity: self.limit,
            });
        }
        let [control, encoder, decoder] = &mut self.critical.slots;
        Ok(match kind {
            stream::UniType::Control => Uni::Control(Self::try_install(control, self.entry, kind)?),
            stream::UniType::QpackEncoder => {
                Uni::QpackEncoder(Self::try_install(encoder, self.entry, kind)?)
            }
            stream::UniType::QpackDecoder => {
                Uni::QpackDecoder(Self::try_install(decoder, self.entry, kind)?)
            }
            stream::UniType::Push => {
                let entry = self.entry.detach();
                if role != event::Role::Client || entry.id.kind() != Kind::ServerUni {
                    return Err(conn::Error::PushStream {
                        stream_id: entry.id.get(),
                        role,
                    });
                }
                entry.body.state = State::Push(push::Push::default());
                Uni::Local(&mut entry.body)
            }
            stream::UniType::Unknown(_) => {
                let body = &mut self.entry.detach().body;
                body.state = State::Unknown;
                Uni::Local(body)
            }
        })
    }

    fn try_install(
        slot: &'a mut Option<Slot<'d>>,
        entry: inline::Occupied<'a, Entry<'d>>,
        kind: stream::UniType,
    ) -> Result<&'a mut Recv<'d>, conn::Error> {
        if let Some(existing) = slot {
            return Err(conn::Error::CriticalExists {
                kind,
                existing: existing.id.get(),
                attempted: entry.get().id.get(),
            });
        }
        let entry = entry.into_inner();
        Ok(&mut slot
            .insert(Slot {
                id: entry.id,
                recv: entry.body.recv,
            })
            .recv)
    }
}

#[derive(Default)]
pub(super) struct CriticalSet<'d> {
    slots: [Option<Slot<'d>>; <Control<'_, '_>>::STREAMS],
}

impl<'d> CriticalSet<'d> {
    pub(super) fn len(&self) -> usize {
        self.slots.iter().flatten().count()
    }

    pub(super) fn contains(&self, id: Id) -> bool {
        self.recv(id).is_some()
    }

    pub(super) fn is_encoder(&self, id: Id) -> bool {
        let [_, encoder, _] = &self.slots;
        encoder.as_ref().is_some_and(|slot| slot.id == id)
    }

    pub(super) fn recv(&self, id: Id) -> Option<&Recv<'d>> {
        self.slots
            .iter()
            .flatten()
            .find(|slot| slot.id == id)
            .map(|slot| &slot.recv)
    }

    pub(super) fn recv_mut(&mut self, id: Id) -> Option<&mut Recv<'d>> {
        self.slots
            .iter_mut()
            .flatten()
            .find(|slot| slot.id == id)
            .map(|slot| &mut slot.recv)
    }

    pub(super) fn select<'a>(
        &'a mut self,
        id: Id,
        entries: &'a mut Ring<'d>,
        limit: usize,
    ) -> Option<Uni<'a, 'd>> {
        Some(match &self.slots {
            [Some(slot), _, _] if slot.id == id => Uni::Control(&mut self.slots[0].as_mut()?.recv),
            [_, Some(slot), _] if slot.id == id => {
                Uni::QpackEncoder(&mut self.slots[1].as_mut()?.recv)
            }
            [_, _, Some(slot)] if slot.id == id => {
                Uni::QpackDecoder(&mut self.slots[2].as_mut()?.recv)
            }
            _ => {
                let active = entries.len();
                let entry = entries.rest_mut().occupied(id)?;
                if matches!(entry.get().body.state, State::Uni) {
                    Uni::Unclassified(Unclassified {
                        entry,
                        critical: self,
                        active,
                        limit,
                    })
                } else {
                    Uni::Local(&mut entry.detach().body)
                }
            }
        })
    }
}

struct Slot<'d> {
    id: Id,
    recv: Recv<'d>,
}

const _: () = assert!(size_of::<Slot<'static>>() == size_of::<(Id, Recv<'static>)>());
