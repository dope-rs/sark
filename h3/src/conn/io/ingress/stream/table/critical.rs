use dope_quic::wire::stream::{Id, Kind};
use o3::depot::map::keyed::inline;

use crate::{
    conn::{
        self, event,
        io::ingress::{
            receive::Recv,
            stream::{
                push,
                table::{Entry, State, Uni},
            },
        },
    },
    stream,
};

pub(in crate::conn::io::ingress::stream) struct Unclassified<'a, 'd> {
    pub(super) entry: inline::Occupied<'a, Entry<'d>>,
    pub(super) critical: &'a mut CriticalSet<'d>,
    pub(super) active: usize,
    pub(super) limit: usize,
}

impl<'d> Unclassified<'_, 'd> {
    pub(in crate::conn::io::ingress::stream) fn recv(&mut self) -> &mut Recv<'d> {
        &mut self.entry.get_mut().body.recv
    }

    pub(in crate::conn::io::ingress::stream) fn classify(
        self,
        kind: stream::UniType,
        role: event::Role,
    ) -> Result<(), conn::Error> {
        let id = self.entry.get().id;
        if !kind.is_critical() && self.active > self.limit {
            return Err(conn::Error::StreamAdmission {
                stream_id: id.get(),
                active: self.active,
                capacity: self.limit,
            });
        }
        if matches!(kind, stream::UniType::Push)
            && (role != event::Role::Client || id.kind() != Kind::ServerUni)
        {
            return Err(conn::Error::PushStream {
                stream_id: id.get(),
                role,
            });
        }
        let [control, encoder, decoder] = &mut self.critical.slots;
        let slot = match kind {
            stream::UniType::Control => control,
            stream::UniType::QpackEncoder => encoder,
            stream::UniType::QpackDecoder => decoder,
            stream::UniType::Push => {
                self.entry.detach().body.state = State::Push(push::Push::default());
                return Ok(());
            }
            stream::UniType::Unknown(_) => {
                self.entry.detach().body.state = State::Unknown;
                return Ok(());
            }
        };
        if let Some(existing) = slot {
            return Err(conn::Error::CriticalExists {
                kind,
                existing: existing.id.get(),
                attempted: id.get(),
            });
        }
        let entry = self.entry.into_inner();
        *slot = Some(Slot {
            id,
            recv: entry.body.recv,
        });
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct CriticalSet<'d> {
    slots: [Option<Slot<'d>>; 3],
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

    pub(super) fn get_mut(&mut self, id: Id) -> Option<Uni<'_, 'd>> {
        let [control, encoder, decoder] = &mut self.slots;
        if let Some(slot) = control.as_mut().filter(|slot| slot.id == id) {
            return Some(Uni::Control(&mut slot.recv));
        }
        if let Some(slot) = encoder.as_mut().filter(|slot| slot.id == id) {
            return Some(Uni::QpackEncoder(&mut slot.recv));
        }
        decoder
            .as_mut()
            .filter(|slot| slot.id == id)
            .map(|slot| Uni::QpackDecoder(&mut slot.recv))
    }
}

struct Slot<'d> {
    id: Id,
    recv: Recv<'d>,
}

const _: () = assert!(size_of::<Slot<'static>>() == size_of::<(Id, Recv<'static>)>());
