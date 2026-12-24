use crate::{reply, request};
use dope_sys::kernel;
use std::fmt;

/// what a session is known by: 32 bytes of the kernel in hex digits
pub struct Ticket([[u8; 2]; 32]);

impl Ticket {
    pub fn create() -> Result<Self, kernel::Error> {
        use dope_sys::System;
        use o3::proof::decimal::Printer;
        let mut bytes = [0; 32];
        System::fill(&mut bytes)?;
        Ok(Self(bytes.map(Printer::<u8>::hex)))
    }
}

impl fmt::Display for Ticket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        use std::{fmt::Error, str::from_utf8};
        f.write_str(from_utf8(self.as_ref()).map_err(|_never| Error)?)
    }
}

impl AsRef<[u8]> for Ticket {
    fn as_ref(&self) -> &[u8] {
        self.0.as_flattened()
    }
}

impl request::Param<'_> for Ticket {
    fn parse(text: request::Text<'_>) -> Result<Self, request::Invalid> {
        let (pairs, rest) = text.raw().as_chunks();
        let Ok(pairs) = pairs.try_into() else {
            return Err(request::Invalid::Type);
        };
        if !rest.is_empty() {
            return Err(request::Invalid::Type);
        }
        for digits in pairs {
            use crate::http::pair;
            pair(digits)?;
        }
        Ok(Self(pairs))
    }

    fn missing() -> Result<Self, request::Invalid> {
        Err(request::Invalid::Auth)
    }
}

impl reply::Value for Ticket {
    fn write(&self, out: &mut reply::Sheet<'_>) {
        out.run(self.as_ref());
    }
}
