use dope::random;

pub(crate) struct Ids {
    salt: random::Salt,
    count: u64,
}

impl Ids {
    pub(crate) fn new(seed: &random::Seed) -> Self {
        use dope::random::Domain;
        Self {
            salt: random::Salt::from_seed(seed, Domain::new(*b"requests", 0)),
            count: 0,
        }
    }

    pub(super) fn next(&mut self) -> u64 {
        self.count += 1;
        self.salt.hash(&self.count)
    }
}
