use dope_manifold::{conn, io};
use std::{cell, rc};

/// a text in memory, counted until its last holder is gone: by the row that keeps it, or by its store
pub struct Made {
    text: Vec<u8>,
    loan: cell::OnceCell<conn::Loan>,
    /// what all texts of its store hold together
    store: Option<rc::Rc<cell::Cell<usize>>>,
}

impl Made {
    pub(super) fn stored(text: Vec<u8>, sum: &rc::Rc<cell::Cell<usize>>) -> Self {
        sum.update(|sum| sum + text.capacity());
        let mut made = Self::from(text);
        made.store = Some(sum.clone());
        made
    }

    /// one text has one loan, however many send it
    pub(super) fn owe(&self, seen: &io::Seen<'_, '_>) -> Result<(), crate::Refusal> {
        if self.store.is_none() && self.loan.get().is_none() {
            let size = self.text.capacity().min(u32::MAX as usize) as u32;
            let loan = seen.lend(size).ok_or(crate::Refusal::Busy)?;
            self.loan.get_or_init(|| loan);
        }
        Ok(())
    }

    /// a file as it is read, no longer than the room it has taken
    pub fn fill(&mut self, part: &[u8]) {
        let free = self.text.capacity() - self.text.len();
        self.text.extend_from_slice(&part[..part.len().min(free)]);
    }

    /// is it on its way to somebody, so that to drop it frees nothing
    pub fn is_out(this: &rc::Rc<Self>) -> bool {
        rc::Rc::strong_count(this) > 1
    }
}

impl From<Vec<u8>> for Made {
    fn from(text: Vec<u8>) -> Self {
        Self {
            text,
            loan: cell::OnceCell::new(),
            store: None,
        }
    }
}

impl AsRef<[u8]> for Made {
    fn as_ref(&self) -> &[u8] {
        &self.text
    }
}

impl Drop for Made {
    fn drop(&mut self) {
        if let Some(sum) = &self.store {
            let size = self.text.capacity();
            sum.update(|sum| sum - size);
        }
    }
}
