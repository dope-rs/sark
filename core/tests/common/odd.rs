use sark::json;

/// a value that is not written as it should be
pub enum Odd {
    Letters,
    Error,
}

impl sark::Encode for Odd {
    fn encode(&self, out: &mut json::Writer<'_>) {
        match self {
            Self::Letters => out.raw("{]"),
            Self::Error => {
                if let Err(error) = "x".parse::<u8>() {
                    out.fail(error.into());
                }
            }
        }
    }
}
