use crate::reply;

/// an answer that is not out yet: what is written, what follows, and what went wrong
#[derive(Default)]
pub struct More {
    pub near: usize,
    pub text: Option<reply::Load>,
    pub head: usize,
    pub then: Option<reply::Then>,
    pub is_lost: bool,
    pub error: Option<crate::Error>,
}

impl From<reply::Sent> for More {
    fn from(sent: reply::Sent) -> Self {
        match sent {
            reply::Sent::Near(near) => Self {
                near,
                ..Self::default()
            },
            reply::Sent::Text(text) => Self {
                text: Some(reply::Load::Own(text)),
                ..Self::default()
            },
            reply::Sent::More(more) => *more,
        }
    }
}

impl More {
    pub(in crate::reply) const fn is_left(&self) -> bool {
        self.text.is_some() || self.then.is_some() || self.is_lost
    }

    pub(in crate::reply) const fn is_far(&self) -> bool {
        matches!(
            self.then,
            Some(reply::Then::File(_) | reply::Then::Later(_))
        )
    }

    pub(in crate::reply) fn push(&mut self, load: reply::Load) {
        self.text = Some(load.join(self.text.take()));
    }
}
