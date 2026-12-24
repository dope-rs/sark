use crate::client;
use dope::timer;
use dope_manifold::io;

pub enum Stop {
    More(timer::Due),
    Full(io::Why),
    Over,
    Fault(client::Over),
}

impl From<client::Over> for Stop {
    fn from(why: client::Over) -> Self {
        Self::Fault(why)
    }
}

impl Stop {
    pub fn answer<'d, P: io::Io<'d>>(
        self,
        io: P,
        due: timer::Due,
    ) -> Result<io::Answer<P>, client::Over> {
        Ok(match self {
            Self::More(own) => io.read().by(due.min(own)),
            Self::Full(why) => {
                use dope_manifold::io::Stall;
                io.again(Stall::new(why)).by(due)
            }
            Self::Over => io.close(),
            Self::Fault(why) => return Err(why),
        })
    }
}
