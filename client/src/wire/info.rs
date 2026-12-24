use sark::head;

/// how the bytes of an answer lie
#[derive(Clone, Copy, Debug)]
pub struct Info {
    pub(crate) status: sark::Status,
    pub(crate) fields: u16,
    pub(crate) gzip: bool,
}

/// a line that is true of the packed body alone
fn is_packed(line: &[u8]) -> bool {
    head::Lines::new(line)
        .any(|(name, _value)| name.is_named("content-encoding") || name.is_named("content-length"))
}

impl Info {
    /// undoes the gzip that we have asked for: the body first, and behind it the lines that are still true
    pub(crate) fn plain(&mut self, text: &[u8], limit: u32) -> Result<Vec<u8>, crate::Fault> {
        use sark::press::Press;
        let count = usize::from(self.fields);
        let (lines, body) = text.split_at_checked(count + 2).ok_or(sark::Refusal::Bad)?;
        let mut plain = Press::unpack(body, limit).map_err(crate::Fault::Gzip)?;
        let size = plain.len();
        plain.reserve_exact(count);
        for line in lines[..count].split_inclusive(|&byte| byte == b'\n') {
            if !is_packed(line) {
                plain.extend_from_slice(line);
            }
        }
        self.fields = (plain.len() - size) as u16;
        Ok(plain)
    }

    pub fn view(self, bytes: &[u8]) -> Result<crate::Answer<'_>, crate::Fault> {
        let count = usize::from(self.fields);
        let (lines, body) = if self.gzip {
            let at = bytes.len().checked_sub(count).ok_or(sark::Refusal::Bad)?;
            let (body, lines) = bytes.split_at(at);
            (lines, body)
        } else {
            let (lines, rest) = bytes.split_at_checked(count).ok_or(sark::Refusal::Bad)?;
            (lines, rest.get(2..).ok_or(sark::Refusal::Bad)?)
        };
        Ok(crate::Answer {
            status: self.status,
            lines: head::Lines::new(lines),
            body,
            attempts: 1,
            origin: None,
        })
    }
}
