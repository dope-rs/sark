use crate::reply;

/// an answer that is not out yet: what is written, what follows, and what went wrong
#[derive(Default)]
pub struct More {
    pub near: usize,
    pub text: Option<reply::Owed>,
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
                text: Some(text.into()),
                ..Self::default()
            },
            reply::Sent::More(more) => *more,
            reply::Sent::Busy => {
                use crate::Refusal;
                Self {
                    is_lost: true,
                    error: Some(Refusal::Busy.into()),
                    ..Self::default()
                }
            }
        }
    }
}

impl More {
    pub(in crate::reply) const fn is_left(&self) -> bool {
        self.text.is_some() || self.then.is_some() || self.is_lost
    }

    /// nothing is said but what is out, and a text
    pub(in crate::reply) const fn is_bare(&self) -> bool {
        self.head == 0 && self.then.is_none() && !self.is_lost && self.error.is_none()
    }

    pub(in crate::reply) const fn is_far(&self) -> bool {
        matches!(
            self.then,
            Some(reply::Then::File(_) | reply::Then::Later(_))
        )
    }
}
