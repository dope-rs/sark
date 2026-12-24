use crate::press::brotli::command;

pub(super) struct Count {
    pub(super) letters: [u32; 512],
    pub(super) commands: [u32; 1024],
    pub(super) distance: [u32; 128],
}

impl Count {
    pub(super) const BLANK: Self = Self {
        letters: [0; 512],
        commands: [0; 1024],
        distance: [0; 128],
    };

    #[inline(always)]
    pub(super) fn command(&mut self, coded: &command::Coded) {
        self.commands[usize::from(coded.code) % 1024] += 1;
        self.distance[usize::from(coded.distance) % 128] += 1;
    }

    pub(super) fn letters(&mut self, letters: &[u16]) {
        for letter in letters {
            self.letters[usize::from(*letter) % 512] += 1;
        }
    }
}
