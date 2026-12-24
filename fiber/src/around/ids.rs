use dope::random;

/// the number of a request as its header and its line in the log say it
pub(super) type Id = [u8; 16];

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

    pub(super) fn next(&mut self) -> Id {
        self.count += 1;
        let id = self.salt.hash(&self.count);
        let mut text = [0; 16];
        for (pair, byte) in text.as_chunks_mut().0.iter_mut().zip(id.to_be_bytes()) {
            use o3::proof::decimal::Printer;
            *pair = Printer::<u8>::hex(byte);
        }
        text
    }
}
