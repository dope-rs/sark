/// an answer as it comes: the lines of its head, an empty one, its body
pub(crate) struct Gather {
    info: Option<crate::Info>,
    text: Vec<u8>,
    pub(super) limit: u32,
    /// it was we who asked for gzip, so we undo it
    ours: bool,
}

impl Gather {
    pub(super) const fn new(limit: u32, ours: bool) -> Self {
        Self {
            info: None,
            text: Vec::new(),
            limit,
            ours,
        }
    }

    pub(super) fn head(&mut self, status: sark::Status, mut lines: Vec<u8>) {
        use crate::wire::read::Told;
        use sark::head::{Fields as _, Lines};
        let mut told = Told::default();
        for (name, value) in Lines::new(&lines) {
            Told::line(&mut told, name.raw(), value.raw());
        }
        self.info = Some(crate::Info {
            status,
            fields: lines.len() as u16,
            gzip: self.ours && told.gzip == Some(true),
        });
        lines.extend_from_slice(b"\r\n");
        self.text = lines;
    }

    pub(super) fn part(&mut self, part: &[u8]) {
        let came = self.text.len() + part.len();
        if self.text.capacity() < came {
            let fields = self.info.map_or(0, |info| usize::from(info.fields));
            let most = fields + 2 + self.limit as usize;
            let size = (2 * came).min(most).max(came);
            self.text.reserve_exact(size - self.text.len());
        }
        self.text.extend_from_slice(part);
    }

    /// all of it is here
    pub(super) fn whole(self) -> Result<(crate::Info, Vec<u8>), crate::Fault> {
        use sark::Refusal;
        let mut info = self.info.ok_or(Refusal::Bad)?;
        let has_body = self.text.len() > usize::from(info.fields) + 2;
        info.gzip &= has_body;
        let text = if info.gzip {
            info.plain(&self.text, self.limit)?
        } else {
            self.text
        };
        Ok((info, text))
    }
}
