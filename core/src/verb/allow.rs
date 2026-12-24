use crate::reply;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Allow(u8);

impl Allow {
    pub const fn only(verb: crate::Verb) -> Self {
        Self(1 << verb as u8)
    }

    pub const fn with(self, verb: crate::Verb) -> Self {
        Self(self.0 | Self::only(verb).0)
    }
}

impl reply::Value for Allow {
    fn write(&self, out: &mut reply::Sheet<'_>) {
        let start = out.size();
        for verb in crate::Verb::ALL {
            if self.0 & Self::only(verb).0 == 0 {
                continue;
            }
            if out.size() != start {
                out.run(", ");
            }
            out.run(verb.as_str());
        }
    }
}

impl reply::Headers for Allow {
    fn write(&self, lines: &mut reply::Lines<'_, '_>) {
        lines.field(
            const {
                use crate::{head::Name, reply::Field};
                &Field::new(Name::answer("allow"))
            },
            self,
        );
    }
}
