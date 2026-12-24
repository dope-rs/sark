use dope_fiber::ask;

/// goes with a `Request` of one's own into `Handle::ask`: whether it changes something at the peer
pub struct Act(bool);

impl From<sark::Verb> for Act {
    fn from(verb: sark::Verb) -> Self {
        Self(!verb.is_safe())
    }
}

impl<Q: crate::Request<W>, W: crate::Wire> ask::Shape<crate::Pool<Q, W>> for Act {
    type Up = ask::Bare;
    type View<'l> = crate::Answer<'l>;
    type Owned = crate::Kept;
    type Error = crate::Error;

    fn view(info: crate::Info, bytes: &[u8]) -> Result<Self::View<'_>, Self::Error> {
        use crate::Miss;
        Ok(info.view(bytes).map_err(Miss::Open)?)
    }

    fn to_owned(answer: Self::View<'_>) -> Result<Self::Owned, Self::Error> {
        Ok(answer.into())
    }

    fn is_kept(&self) -> bool {
        self.0
    }
}
