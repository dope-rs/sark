use crate::upgrade;
use dope::random;

pub struct Keys {
    salt: random::Salt,
    link: u64,
    next: u64,
}

impl Keys {
    pub const fn new(salt: random::Salt) -> Self {
        Self {
            salt,
            link: 0,
            next: 0,
        }
    }

    /// the keys of one more connection
    pub fn fork(&mut self) -> Self {
        self.link += 1;
        Self {
            salt: self.salt.clone(),
            link: self.link,
            next: 0,
        }
    }

    fn word(&mut self) -> u64 {
        self.next += 1;
        self.salt.hash(&(self.link, self.next))
    }

    pub(crate) fn mask(&mut self) -> [u8; 4] {
        (self.word() as u32).to_ne_bytes()
    }

    pub(super) fn key(&mut self) -> upgrade::Key {
        let seed = [self.word(), self.word()].map(u64::to_ne_bytes);
        let mut key = [0; 16];
        key.copy_from_slice(seed.as_flattened());
        upgrade::Key::new(key)
    }
}
