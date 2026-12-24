use dope_manifold::io;
use dope_quic::stream;

/// the pile of one connection, and the bodies that wait for a share of it
#[derive(Default)]
pub(crate) struct Queue {
    pub pile: sark::Pile,
    waits: Vec<(stream::Id, u64)>,
}

impl Queue {
    pub(crate) fn wait(&mut self, id: stream::Id, room: &sark::Room) {
        if let sark::Room::Short(need) = *room
            && self.waits.iter().all(|wait| wait.0 != id)
        {
            self.waits.push((id, need));
        }
    }

    /// it is all here, or it is cut
    pub(crate) fn leave(&mut self, id: stream::Id) {
        self.waits.retain(|wait| wait.0 != id);
    }

    /// a turn of the connection, if one who stands would find his share now
    pub(crate) fn ring(&self, seen: &io::Seen<'_, '_>) {
        let held = self.pile.held();
        let mut waits = self.waits.iter();
        if waits.any(|wait| sark::Pile::fits(held, wait.1)) {
            seen.wake().wake();
        }
    }

    /// the next one who would find a share beside `held`
    pub(crate) fn next(&mut self, held: &mut u64) -> Option<stream::Id> {
        let mut waits = self.waits.iter();
        let at = waits.position(|wait| sark::Pile::fits(*held, wait.1))?;
        let (id, need) = self.waits.remove(at);
        *held += need;
        Some(id)
    }
}
