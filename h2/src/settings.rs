use sark::pack::rows;

const TABLE: u16 = 1;
pub(crate) const PUSH: u16 = 2;
pub(crate) const STREAMS: u16 = 3;
pub(crate) const WINDOW: u16 = 4;
const FRAME: u16 = 5;
pub(crate) const LIST: u16 = 6;

/// what the peer has said of itself, RFC 9113 6.5.2
#[derive(Debug)]
pub(crate) struct Settings {
    pub(crate) table: u32,
    pub(crate) window: i32,
    pub(crate) frame: u32,
    near: u32,
    /// it has heard ours
    pub(crate) is_heard: bool,
}

const _: () = assert!(Settings::INITIAL.least() == Settings::INITIAL.near);

impl Settings {
    pub(crate) const INITIAL: Self = Self {
        table: rows::Entry::TABLE as u32,
        window: 65535,
        frame: 16384,
        near: 16384,
        is_heard: false,
    };

    pub(crate) const fn near(&self) -> usize {
        self.near as usize
    }

    const fn least(&self) -> u32 {
        let window = if self.window < 0 {
            0
        } else {
            self.window as u32
        };
        if window < self.frame {
            window
        } else {
            self.frame
        }
    }

    /// the smallest table that was named, and by which steps the window of each stream moves
    pub(crate) fn read(
        &mut self,
        rows: &[[u8; 6]],
    ) -> Result<(u32, impl Iterator<Item = (i32, i32)> + use<>), crate::Fault> {
        let old = self.window;
        let mut peak = old;
        let mut low = u32::MAX;
        for &[hi, lo, a, b, c, d] in rows {
            let n = u32::from_be_bytes([a, b, c, d]);
            match u16::from_be_bytes([hi, lo]) {
                TABLE => {
                    self.table = n;
                    low = low.min(n);
                }
                WINDOW => {
                    use crate::Code;
                    let window = i32::try_from(n);
                    self.window = window.map_err(|_range| crate::Fault::end(Code::Flow))?;
                    peak = peak.max(self.window);
                }
                FRAME if (Self::INITIAL.frame..=0xff_ffff).contains(&n) => self.frame = n,
                PUSH if n <= 1 => {}
                PUSH | FRAME => return Err(crate::Fault::BAD),
                _ => {}
            }
        }
        self.near = self.least();
        Ok((
            low,
            [(old, peak), (peak, self.window)]
                .into_iter()
                .filter(|(a, b)| a != b),
        ))
    }
}
