/// how the bytes of an answer lie
#[derive(Clone, Copy, Debug)]
pub struct Info {
    pub(crate) status: sark::Status,
    pub(crate) fields: u16,
    pub(crate) gzip: bool,
}

impl Info {
    pub fn view(self, bytes: &[u8]) -> Result<crate::Answer<'_>, crate::Fault> {
        use sark::{Refusal, head::Lines};
        let count = usize::from(self.fields);
        let (lines, body) = if self.gzip {
            let at = bytes.len().checked_sub(count).ok_or(Refusal::Bad)?;
            let (body, lines) = bytes.split_at(at);
            (lines, body)
        } else {
            let (lines, rest) = bytes.split_at_checked(count).ok_or(Refusal::Bad)?;
            (lines, rest.get(2..).ok_or(Refusal::Bad)?)
        };
        Ok(crate::Answer {
            status: self.status,
            lines: Lines::new(lines),
            body,
            attempts: 1,
            origin: None,
        })
    }
}
