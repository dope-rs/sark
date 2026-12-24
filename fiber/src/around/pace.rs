use crate::run;
use dope::{random, timer};
use dope_manifold::conn;

const PLACES: usize = 8;
const SETS: usize = 4096;

pub(crate) struct Pace {
    step: u64,
    span: u64,
    salt: random::Salt,
    seen: Box<[[[u64; 2]; PLACES]]>,
}

impl Pace {
    pub(crate) fn new<S: run::Server>(seed: &random::Seed) -> Option<Self> {
        use dope::random::Domain;
        let (step, span) = const {
            match S::RATE {
                Some(rate) => Some(rate.steps()),
                None => None,
            }
        }?;
        Some(Self {
            step,
            span,
            salt: random::Salt::from_seed(seed, Domain::new(*b"httprate", 0)),
            seen: vec![[[0; 2]; PLACES]; SETS].into(),
        })
    }

    pub(super) fn take(&mut self, peer: conn::Peer, now: timer::Tick) -> Result<(), sark::Refusal> {
        let (peer, now) = (self.salt.hash(&peer), now.ns());
        let [first, rest @ ..] = &mut self.seen[peer as usize % SETS];
        let rank = |[who, end]: &[u64; 2]| (*who != peer, *end);
        let place = rest.iter_mut().fold(first, |best, place| {
            if rank(place) < rank(best) {
                place
            } else {
                best
            }
        });
        let [who, end] = *place;
        let left = if who == peer {
            end.saturating_sub(now)
        } else {
            0
        };
        let next = left + self.step;
        if next > self.span {
            let wait = (next - self.span).div_ceil(1_000_000_000);
            return Err(sark::Refusal::Often(wait as u32));
        }
        *place = [peer, now + next];
        Ok(())
    }
}
