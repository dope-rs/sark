use crate::window;
use dope_manifold::io;

/// the windows of all streams together
pub(crate) struct Trunk {
    pub(crate) cap: crate::Cap,
    grant: window::Grant,
    /// the bodies that wait until they are whole
    pub(crate) pile: sark::Pile,
}

impl Default for Trunk {
    fn default() -> Self {
        Self {
            cap: crate::Cap::new(crate::Settings::INITIAL.window),
            grant: window::Grant::new(crate::BUDGET),
            pile: sark::Pile::default(),
        }
    }
}

impl Trunk {
    pub(crate) fn is_few(&self) -> bool {
        self.cap.left() < crate::Settings::INITIAL.frame as usize
    }

    /// what is left of the peer's window behind a part of a body, if it may send so much
    pub(crate) fn less(&self, size: u32) -> Option<window::Grant> {
        self.grant.less(size)
    }

    /// that part came, and the peer may send as much again
    pub(crate) fn came<B>(
        &mut self,
        left: window::Grant,
        space: &mut io::Space<'_, B>,
    ) -> Result<(), crate::Code> {
        self.grant = left;
        if let Some(more) = self.grant.lacks(crate::BUDGET.into(), 0, u64::MAX) {
            use crate::Frame;
            space
                .put(&Frame::window(None, more))
                .map_err(|_stall| crate::Code::Internal)?;
            self.grant.give(more);
        }
        Ok(())
    }
}
