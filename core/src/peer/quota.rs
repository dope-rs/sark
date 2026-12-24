use dope::timer;

const MOST: u8 = 128;
const SPAN: timer::Span = timer::Span::ms(1000);
const KINDS: usize = crate::Cost::Broken as usize + 1;

/// what a peer may cost us within one second
#[derive(Debug)]
pub struct Quota {
    until: timer::Due,
    count: [u8; KINDS],
}

impl Quota {
    pub const NEW: Self = Self {
        until: timer::Due::NONE,
        count: [0; KINDS],
    };

    pub fn charge(&mut self, cost: crate::Cost, now: timer::Tick) -> Result<(), crate::Spent> {
        if self.until.is_none() || self.until.is_past(now) {
            self.until = now.after(SPAN);
            self.count = [0; KINDS];
        }
        let count = &mut self.count[cost as usize];
        *count += 1;
        if *count == MOST {
            Err(crate::Spent)
        } else {
            Ok(())
        }
    }
}
