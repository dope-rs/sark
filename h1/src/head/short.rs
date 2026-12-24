/// why a head cannot be answered by its page
#[derive(Clone, Copy, Debug)]
pub(crate) enum Short {
    /// not all of it has come
    More,
    Refused(sark::Refusal),
}

impl From<sark::Refusal> for Short {
    fn from(refusal: sark::Refusal) -> Self {
        Self::Refused(refusal)
    }
}

impl From<crate::Fault> for Short {
    fn from(fault: crate::Fault) -> Self {
        match fault {
            crate::Fault::More => Self::More,
            crate::Fault::Bad => Self::Refused(sark::Refusal::Bad),
            crate::Fault::Expect => Self::Refused(sark::Refusal::Expect),
        }
    }
}
