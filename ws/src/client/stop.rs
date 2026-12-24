use crate::client;
use dope::timer;
use dope_manifold::io;

pub enum Stop {
    More(timer::Due),
    /// what is said back does not fit
    Full,
    Over,
    Fault(client::Over),
}

impl From<client::Over> for Stop {
    fn from(why: client::Over) -> Self {
        Self::Fault(why)
    }
}

impl Stop {
    /// what the turn waits for; `out` is where it was written to
    pub fn pause<'w, L>(
        self,
        out: &mut impl io::Out<'w, L>,
        due: timer::Due,
    ) -> Result<io::Pause, client::Over> {
        use dope_manifold::io::Step;
        Ok(match self {
            Self::More(own) => Step::Read.by(due.min(own)),
            Self::Full => out.tide().full().by(due),
            Self::Over => Step::Close.into(),
            Self::Fault(why) => return Err(why),
        })
    }
}
