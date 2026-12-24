use std::rc;

/// an answer that outlives its connection
#[derive(Clone, Debug)]
pub struct Kept {
    pub status: sark::Status,
    pub body: Vec<u8>,
    pub attempts: u8,
    lines: Vec<u8>,
    origin: Option<rc::Rc<crate::Origin>>,
}

impl From<crate::Answer<'_>> for Kept {
    fn from(answer: crate::Answer<'_>) -> Self {
        Self {
            status: answer.status,
            body: answer.body.to_vec(),
            attempts: answer.attempts,
            lines: answer.lines.as_bytes().to_vec(),
            origin: answer.origin,
        }
    }
}

impl Kept {
    pub fn answer(&self) -> crate::Answer<'_> {
        use sark::head::Lines;
        crate::Answer {
            status: self.status,
            lines: Lines::new(&self.lines),
            body: &self.body,
            attempts: self.attempts,
            origin: self.origin.clone(),
        }
    }
}
